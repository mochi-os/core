// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
	"mellium.im/xmpp/jid"
)

// An xmpp_apps is the apps the engine calls, played by the test: chat's
// acceptance rule, people's roster and friends, and the person's profile.
// It records each call.
type xmpp_apps struct {
	lock    sync.Mutex
	accept  map[string]bool
	friends map[string][]any
	avatar  []byte
	calls   []map[string]any
}

func (env *xmpp_env) apps(t *testing.T) *xmpp_apps {
	t.Helper()
	fake := &xmpp_apps{accept: map[string]bool{}, friends: map[string][]any{}}
	saved_call := activitypub_call
	activitypub_call = func(user *User, a *App, function string, args Map) (any, error) {
		fake.lock.Lock()
		defer fake.lock.Unlock()
		call := map[string]any{"user": user.UID, "function": function}
		for key, value := range args {
			call[key] = value
		}
		fake.calls = append(fake.calls, call)
		switch function {
		case "linked/accept":
			return fake.accept[user.UID+" "+args["person"].(string)], nil
		case "xmpp/friends":
			return fake.friends[user.UID], nil
		case "profile/media":
			if fake.avatar != nil {
				return map[string]any{"avatar": map[string]any{"data": fake.avatar, "type": "image/png"}}, nil
			}
			return map[string]any{}, nil
		case "activitypub/profile":
			return map[string]any{}, nil
		}
		return nil, nil
	}
	functions := map[string]AppFunction{}
	for _, name := range []string{"linked/accept", "xmpp/roster", "xmpp/friends", "profile/media", "activitypub/profile"} {
		functions[name] = AppFunction{Function: name}
	}
	apps_lock.Lock()
	saved_apps := apps
	apps = map[string]*App{"fake": {id: "fake", internal: &AppVersion{Services: []string{"chat", "people", "friends", "contacts"}, Functions: functions}}}
	apps_lock.Unlock()
	resolution_invalidate()
	// The engine's queued work calls the apps until the environment ends.
	env.restore(func() {
		activitypub_call = saved_call
		apps_lock.Lock()
		apps = saved_apps
		apps_lock.Unlock()
	})
	return fake
}

// allow has a user's chat take whoever an address names.
func (fake *xmpp_apps) allow(user *User, address string) {
	fake.lock.Lock()
	fake.accept[user.UID+" xmpp:"+address] = true
	fake.lock.Unlock()
	xmpp_acceptances_lock.Lock()
	xmpp_acceptances = map[string]xmpp_acceptance{}
	xmpp_acceptances_lock.Unlock()
}

// called answers the calls of a function matching every pair given.
func (fake *xmpp_apps) called(function string, pairs ...any) []map[string]any {
	fake.lock.Lock()
	defer fake.lock.Unlock()
	var out []map[string]any
	for _, call := range fake.calls {
		if call["function"] != function {
			continue
		}
		all := true
		for i := 0; i+1 < len(pairs); i += 2 {
			all = all && call[pairs[i].(string)] == pairs[i+1]
		}
		if all {
			out = append(out, call)
		}
	}
	return out
}

// pair is two clients online, alice's and bob's.
func (env *xmpp_env) pair(t *testing.T) (*xmpp_test_client, *xmpp_test_client) {
	t.Helper()
	a, err := env.connect(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "")
	if err != nil {
		t.Fatal(err)
	}
	b, err := env.connect(t, "bob@example.com", env.mint(t, env.bob, "x2", "Phone"), "")
	if err != nil {
		t.Fatal(err)
	}
	a.online(t)
	b.online(t)
	return a, b
}

// TestXMPPMessages: a message between two accounts here reaches the other's
// client and their chat, and the sender's chat as their own; one from someone
// the recipient's chat does not take is passed over unseen; one that finds no
// client online waits for the next; typing goes through and to chat; and a
// message to oneself goes nowhere but one's other clients.
func TestXMPPMessages(t *testing.T) {
	env := create_xmpp_server_env(t)
	fake := env.apps(t)
	a, b := env.pair(t)

	a.send(t, `<message xmlns="jabber:client" to="bob@example.com" type="chat" id="m1"><body>Hello Bob</body></message>`)
	env.log.find(t, "message", func(e map[string]any) bool {
		return e["account"] == "x1" && e["own"] == true && e["conversation"] == "xmpp:bob@example.com" && e["body"] == "Hello Bob"
	})
	b.silent(t, "THE POINT: a stranger's message reached bob though his chat does not take it", "Hello Bob")
	if len(fake.called("linked/accept", "user", "u-bob", "person", "xmpp:alice@example.com")) != 1 {
		t.Errorf("bob's chat was asked %d times", len(fake.called("linked/accept", "user", "u-bob")))
	}

	fake.allow(env.bob, "alice@example.com")
	a.send(t, `<message xmlns="jabber:client" to="bob@example.com" type="chat" id="m2"><body>Hello again</body><markable xmlns="urn:xmpp:chat-markers:0"/></message>`)
	got := b.expect(t, "THE POINT: alice's message at bob's client", "Hello again")
	if !strings.Contains(got, `from="`+a.full.String()+`"`) {
		t.Errorf("message = %s", got)
	}
	env.log.find(t, "message", func(e map[string]any) bool {
		return e["account"] == "x2" && e["own"] == false && e["conversation"] == "xmpp:alice@example.com" && e["from"] == "xmpp:alice@example.com" && e["name"] == "alice" && e["id"] == "m2"
	})

	// Typing reaches bob and his chat.
	a.send(t, `<message xmlns="jabber:client" to="bob@example.com" type="chat"><composing xmlns="http://jabber.org/protocol/chatstates"/></message>`)
	b.expect(t, "the typing", "composing")
	env.log.find(t, "typing", func(e map[string]any) bool { return e["account"] == "x2" && e["typing"] == true })

	// Bob's client goes; the next message waits for the one after.
	b.session.Close()
	wait(t, "bob's client to go", func() bool { return xmpp_resource_get("bob@example.com", b.full.Resourcepart()) == nil })
	a.send(t, `<message xmlns="jabber:client" to="bob@example.com" type="chat" id="m3"><body>While away</body></message>`)
	wait(t, "the message kept", func() bool {
		found, _ := db_user_brief(env.bob, "networks").exists("select 1 from offline where account='x2'")
		return found
	})
	c, err := env.connect(t, "bob@example.com", env.mint(t, env.bob, "x2", "Laptop"), "")
	if err != nil {
		t.Fatal(err)
	}
	c.silent(t, "a kept message before the client was online", "While away")
	c.online(t)
	kept := c.expect(t, "THE POINT: the kept message on coming online", "While away")
	if !strings.Contains(kept, "urn:xmpp:delay") {
		t.Errorf("kept message carries no delay: %s", kept)
	}
	if found, _ := db_user_brief(env.bob, "networks").exists("select 1 from offline where account='x2'"); found {
		t.Error("the kept message was kept after it was handed over")
	}

	// To oneself: alice's other client, and not chat.
	env.log.lock.Lock()
	before := len(env.log.events)
	env.log.lock.Unlock()
	a2, err := env.connect(t, "alice@example.com", env.mint(t, env.alice, "x1", "Laptop"), "")
	if err != nil {
		t.Fatal(err)
	}
	a2.online(t)
	a.expect(t, "the other client online", "<presence", `from="`+a2.full.String()+`"`)
	a.send(t, `<message xmlns="jabber:client" to="alice@example.com" type="chat" id="m4"><body>Note to self</body></message>`)
	a2.expect(t, "the note at the other client", "Note to self")
	time.Sleep(200 * time.Millisecond)
	env.log.lock.Lock()
	for _, e := range env.log.events[before:] {
		if e["body"] == "Note to self" {
			t.Errorf("a note to self went to chat: %v", e)
		}
	}
	env.log.lock.Unlock()
}

// TestXMPPSubscriptions: a subscription request between two accounts waits
// in the other's client and in their people, and approving it lets presence
// through one way, then both; a contact's presence reaches the client and
// chat, by its most present resource; a client coming online asks for its
// contacts' presence; and ending it all takes the contact off the roster.
func TestXMPPSubscriptions(t *testing.T) {
	env := create_xmpp_server_env(t)
	fake := env.apps(t)
	a, b := env.pair(t)

	a.send(t, `<presence xmlns="jabber:client" to="bob@example.com" type="subscribe"/>`)
	b.expect(t, "THE POINT: the request at bob's client", `type="subscribe"`, `from="alice@example.com"`)
	a.expect(t, "the roster push of the request", "jabber:iq:roster", `ask="subscribe"`)
	wait(t, "THE POINT: bob's people told of the invitation", func() bool {
		return len(fake.called("xmpp/roster", "user", "u-bob", "address", "alice@example.com", "event", "invite", "pending", true)) == 1
	})

	b.send(t, `<presence xmlns="jabber:client" to="alice@example.com" type="subscribed"/>`)
	a.expect(t, "the approval", `type="subscribed"`, `from="bob@example.com"`)
	a.expect(t, "the roster push of the approval", "jabber:iq:roster", `subscription="to"`)
	a.expect(t, "THE POINT: bob's presence, once alice may see it", `from="`+b.full.String()+`"`)
	wait(t, "alice's people told of the acceptance", func() bool {
		return len(fake.called("xmpp/roster", "user", "u-alice", "address", "bob@example.com", "event", "accept", "subscription", "to")) == 1
	})
	if item := xmpp_roster_item(&xmpp_account{user: env.bob, id: "x2"}, "alice@example.com"); item == nil || item.subscription != "from" || item.pending {
		t.Errorf("bob's item = %+v", item)
	}

	// Bob's presence changes: alice and her chat are told; alice's own does
	// not reach bob, who does not see it yet.
	b.send(t, `<presence xmlns="jabber:client"><show>away</show><status>Lunch</status></presence>`)
	a.expect(t, "bob away", "away</show>")
	env.log.find(t, "presence", func(e map[string]any) bool {
		return e["account"] == "x1" && e["from"] == "xmpp:bob@example.com" && e["status"] == "away" && e["message"] == "Lunch"
	})
	a.send(t, `<presence xmlns="jabber:client"><show>dnd</show></presence>`)
	b.silent(t, "THE POINT: alice's presence reached bob, who is not subscribed to it", "dnd</show>")

	// The other way: both.
	b.send(t, `<presence xmlns="jabber:client" to="alice@example.com" type="subscribe"/>`)
	a.expect(t, "bob's request", `type="subscribe"`, `from="bob@example.com"`)
	a.send(t, `<presence xmlns="jabber:client" to="bob@example.com" type="subscribed"/>`)
	b.expect(t, "the roster push", "jabber:iq:roster", `subscription="both"`)
	b.expect(t, "alice's presence once bob may see it", "dnd</show>")

	// A new client of alice's asks for her contacts' presence.
	a2, err := env.connect(t, "alice@example.com", env.mint(t, env.alice, "x1", "Laptop"), "")
	if err != nil {
		t.Fatal(err)
	}
	a2.online(t)
	a2.expect(t, "THE POINT: bob's presence, asked for on coming online", `from="`+b.full.String()+`"`, "away</show>")

	// The roster as the client asks for it.
	a.send(t, `<iq xmlns="jabber:client" type="get" id="r1"><query xmlns="jabber:iq:roster"/></iq>`)
	roster := a.expect(t, "the roster", `id="r1"`)
	if !strings.Contains(roster, `jid="bob@example.com"`) || !strings.Contains(roster, `subscription="both"`) {
		t.Errorf("roster = %s", roster)
	}

	// Bob goes; alice and her chat hear he is offline.
	b.send(t, `<presence xmlns="jabber:client" type="unavailable"/>`)
	env.log.find(t, "presence", func(e map[string]any) bool { return e["account"] == "x1" && e["status"] == "offline" })

	// Alice removes bob: both subscriptions end, he is told, and off he goes.
	b.online(t)
	a.send(t, `<iq xmlns="jabber:client" type="set" id="r2"><query xmlns="jabber:iq:roster"><item jid="bob@example.com" subscription="remove"/></query></iq>`)
	a.expect(t, "the removal pushed", `subscription="remove"`)
	b.expect(t, "THE POINT: bob told alice withdrew", `type="unsubscribed"`, `from="alice@example.com"`)
	if item := xmpp_roster_item(&xmpp_account{user: env.alice, id: "x1"}, "bob@example.com"); item != nil {
		t.Errorf("alice still has bob: %+v", item)
	}
	if item := xmpp_roster_item(&xmpp_account{user: env.bob, id: "x2"}, "alice@example.com"); item != nil && item.subscription != "none" {
		t.Errorf("bob's item after the removal = %+v", item)
	}
}

// TestXMPPAccepted: someone on the roster writes without chat being asked;
// a stranger is asked of chat once a minute, and the user writing to them
// asks again.
func TestXMPPAccepted(t *testing.T) {
	env := create_xmpp_server_env(t)
	fake := env.apps(t)
	bob := &xmpp_account{user: env.bob, id: "x2"}
	alice := mustjid("alice@example.com")
	if xmpp_accepted(bob, alice) || xmpp_accepted(bob, alice) {
		t.Fatal("a stranger was taken")
	}
	if n := len(fake.called("linked/accept")); n != 1 {
		t.Errorf("chat was asked %d times in the minute", n)
	}
	xmpp_accepted_forget(bob, alice)
	fake.lock.Lock()
	fake.accept["u-bob xmpp:alice@example.com"] = true
	fake.lock.Unlock()
	if !xmpp_accepted(bob, alice) {
		t.Error("THE POINT: once forgotten, chat's new answer was not asked")
	}
	xmpp_roster_save(bob, &xmpp_item{address: "carol@remote.test", subscription: "to"})
	before := len(fake.called("linked/accept"))
	if !xmpp_accepted(bob, mustjid("carol@remote.test")) || len(fake.called("linked/accept")) != before {
		t.Error("THE POINT: a contact was not taken without asking chat")
	}
}

// TestXMPPFriends: the user's friends with an XMPP address are on the roster
// both ways - by their contact card, or by their account here - and come and
// go with the friendship.
func TestXMPPFriends(t *testing.T) {
	env := create_xmpp_server_env(t)
	fake := env.apps(t)
	fake.friends["u-alice"] = []any{map[string]any{"person": "e-bob", "name": "Bob", "addresses": []any{}}, map[string]any{"person": "e-remote", "name": "Carol", "addresses": []any{"xmpp:carol@remote.test"}}}
	fake.friends["u-bob"] = []any{map[string]any{"person": "e-alice", "name": "Alice", "addresses": []any{}}}
	a, b := env.pair(t)
	a.send(t, `<iq xmlns="jabber:client" type="get" id="r1"><query xmlns="jabber:iq:roster"/></iq>`)
	roster := a.expect(t, "the roster", `id="r1"`)
	for _, want := range []string{`jid="bob@example.com" subscription="both" name="Bob"`, `jid="carol@remote.test" subscription="both" name="Carol"`} {
		if !strings.Contains(roster, want) {
			t.Errorf("THE POINT: roster lacks %s: %s", want, roster)
		}
	}
	b.send(t, `<presence xmlns="jabber:client"><show>chat</show></presence>`)
	a.expect(t, "a friend's presence", `from="`+b.full.String()+`"`, "chat</show>")
	a.send(t, `<iq xmlns="jabber:client" type="set" id="r2"><query xmlns="jabber:iq:roster"><item jid="bob@example.com" subscription="remove"/></query></iq>`)
	a.expect(t, "a friend cannot be removed here", `id="r2"`, "not-allowed")

	fake.lock.Lock()
	fake.friends["u-alice"] = fake.friends["u-alice"][1:]
	fake.lock.Unlock()
	xmpp_friends_changed(env.alice)
	a.expect(t, "THE POINT: the friendship's end pushed", `jid="bob@example.com" subscription="remove"`)
}

// TestXMPPFriendsHeld: a friend's hosted account here is known by the
// address its handle makes, whatever its identifier names, and one on a
// handle the friend does not hold is none: bob's XMPP and Matrix rows naming
// carol in their identifiers are on alice's roster and her friends as bob's,
// and his Matrix row on the carol handle, which is not his, is not.
func TestXMPPFriendsHeld(t *testing.T) {
	env := create_xmpp_server_env(t)
	fake := env.apps(t)
	fake.friends["u-alice"] = []any{map[string]any{"person": "e-bob", "name": "Bob", "addresses": []any{}}}
	db_open("db/users.db").exec("insert into handles (domain, name, user, kind, created) values ('example.com', 'carol', 'u-alice', 'handle', 1)")
	bob := db_user_brief(env.bob, "user")
	bob.exec("update accounts set identifier='carol@example.com' where id='x2'")
	bob.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('m2', 'matrix', '', '@carol:example.com', '{\"hosted\":true,\"handle\":\"bob\",\"domain\":\"example.com\"}', 2, 1)")
	bob.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('m3', 'matrix', '', '@carol:example.com', '{\"hosted\":true,\"handle\":\"carol\",\"domain\":\"example.com\"}', 3, 1)")
	xmpp_friend_lists_lock.Lock()
	xmpp_friend_lists = map[string]xmpp_friend_list{}
	xmpp_friend_lists_lock.Unlock()
	roster := xmpp_friends(xmpp_hosted_of(env.alice, account_hosted_get(env.alice, "x1")))
	if roster["bob@example.com"] != "Bob" || len(roster) != 1 {
		t.Errorf("THE POINT: alice's friends on XMPP = %v", roster)
	}
	for network, want := range map[string]string{"xmpp": "bob@example.com", "matrix": "@bob:example.com"} {
		if friends := friends_hosted(env.alice, network); friends[want] != "Bob" || len(friends) != 1 {
			t.Errorf("THE POINT: alice's friends on %s = %v", network, friends)
		}
	}
}

// TestXMPPBlocking: a client blocks and unblocks people and domains on the
// user's own block list, which every client of the account is told of; a
// blocked person's message is refused and the user's to them too.
func TestXMPPBlocking(t *testing.T) {
	env := create_xmpp_server_env(t)
	fake := env.apps(t)
	fake.allow(env.alice, "bob@example.com")
	a, b := env.pair(t)
	a.send(t, `<iq xmlns="jabber:client" type="set" id="k1"><block xmlns="urn:xmpp:blocking"><item jid="bob@example.com"/><item jid="spam.test"/></block></iq>`)
	a.expect(t, "the block answered", `id="k1"`, `type="result"`)
	a.expect(t, "the block pushed", "<block", "urn:xmpp:blocking")
	if !actor_blocked(env.alice, "xmpp:bob@example.com") || !blocked_by(db_user(env.alice, "user"), "spam.test") {
		t.Fatal("THE POINT: the blocks are not on the user's block list")
	}
	a.send(t, `<iq xmlns="jabber:client" type="get" id="k2"><blocklist xmlns="urn:xmpp:blocking"/></iq>`)
	list := a.expect(t, "the block list", `id="k2"`)
	if !strings.Contains(list, `jid="bob@example.com"`) || !strings.Contains(list, `jid="spam.test"`) {
		t.Errorf("block list = %s", list)
	}

	b.send(t, `<message xmlns="jabber:client" to="alice@example.com" type="chat" id="x1"><body>Blocked hello</body></message>`)
	b.expect(t, "THE POINT: bob's message refused", `id="x1"`, `type="error"`, "service-unavailable")
	a.silent(t, "a blocked message reached alice", "Blocked hello")
	a.send(t, `<message xmlns="jabber:client" to="bob@example.com" type="chat" id="x2"><body>To blocked</body></message>`)
	a.expect(t, "alice's own message to bob refused", `id="x2"`, "urn:xmpp:blocking:errors")
	b.silent(t, "alice's message reached the person she blocked", "To blocked")

	a.send(t, `<iq xmlns="jabber:client" type="set" id="k3"><unblock xmlns="urn:xmpp:blocking"/></iq>`)
	a.expect(t, "the unblock answered", `id="k3"`, `type="result"`)
	if actor_blocked(env.alice, "xmpp:bob@example.com") || blocked_by(db_user(env.alice, "user"), "spam.test") {
		t.Error("unblocking all left blocks")
	}
	if target, ok := actor_target(" xmpp:Bob@Example.com "); !ok || target != "xmpp:bob@example.com" {
		t.Errorf("an XMPP address as a block target = %q %v", target, ok)
	}
}

// TestXMPPAnswers: the server answers an account's vCard - its name and the
// user's avatar - to its own client and to anyone asking, and refuses a
// change; discovery of the server, of an account and of Mochi's own
// sessions, and pings.
func TestXMPPAnswers(t *testing.T) {
	env := create_xmpp_server_env(t)
	fake := env.apps(t)
	fake.avatar = []byte("\x89PNG avatar")
	a, b := env.pair(t)
	a.send(t, `<iq xmlns="jabber:client" type="get" id="v1"><vCard xmlns="vcard-temp"/></iq>`)
	card := a.expect(t, "alice's own vCard", `id="v1"`)
	if !strings.Contains(card, "Alice</FN>") || !strings.Contains(card, "image/png</TYPE>") {
		t.Errorf("THE POINT: vCard = %s", card)
	}
	b.send(t, `<iq xmlns="jabber:client" type="get" id="v2" to="alice@example.com"><vCard xmlns="vcard-temp"/></iq>`)
	if got := b.expect(t, "alice's vCard to bob", `id="v2"`); !strings.Contains(got, "Alice</FN>") || !strings.Contains(got, `from="alice@example.com"`) {
		t.Errorf("vCard to bob = %s", got)
	}
	a.send(t, `<iq xmlns="jabber:client" type="set" id="v3"><vCard xmlns="vcard-temp"><FN>Mallory</FN></vCard></iq>`)
	a.expect(t, "a change refused", `id="v3"`, "not-allowed")

	a.send(t, `<iq xmlns="jabber:client" type="get" id="d1" to="example.com"><query xmlns="http://jabber.org/protocol/disco#info"/></iq>`)
	if got := a.expect(t, "the server's features", `id="d1"`); !strings.Contains(got, `category="server"`) || !strings.Contains(got, "urn:xmpp:blocking") {
		t.Errorf("server = %s", got)
	}
	b.send(t, `<iq xmlns="jabber:client" type="get" id="d2" to="alice@example.com"><query xmlns="http://jabber.org/protocol/disco#info"/></iq>`)
	b.expect(t, "the account", `id="d2"`, `category="account"`)
	// What Conversations needs before it reads the account's bookmarks
	// rather than private storage, which Mochi does not keep.
	a.send(t, `<iq xmlns="jabber:client" type="get" id="d4" to="alice@example.com"><query xmlns="http://jabber.org/protocol/disco#info"/></iq>`)
	a.expect(t, "THE POINT: the account to its own clients", `id="d4"`, `"http://jabber.org/protocol/pubsub#publish-options"`, `"http://jabber.org/protocol/pubsub#config-node-max"`, `"urn:xmpp:bookmarks:1#compat"`)
	b.send(t, `<iq xmlns="jabber:client" type="get" id="d3" to="alice@example.com/mochi"><query xmlns="http://jabber.org/protocol/disco#info"/></iq>`)
	b.expect(t, "Mochi's own sessions as a client", `id="d3"`, "urn:xmpp:chat-markers:0")
	a.send(t, `<iq xmlns="jabber:client" type="get" id="p1" to="example.com"><ping xmlns="urn:xmpp:ping"/></iq>`)
	a.expect(t, "the ping", `id="p1"`, `type="result"`)
	a.send(t, `<iq xmlns="jabber:client" type="get" id="n1" to="notices@example.com"><vCard xmlns="vcard-temp"/></iq>`)
	a.expect(t, "the notices address's name", `id="n1"`, "Mochi</FN>")
}

// TestXMPPHostedConversation: chat holds a conversation through a hosted
// account as through a linked one - messages, corrections, withdrawals,
// typing, read markers and presence go out from Mochi's own sessions - and
// a file shared with it is fetched.
func TestXMPPHostedConversation(t *testing.T) {
	env := create_xmpp_server_env(t)
	fake := env.apps(t)
	fake.allow(env.bob, "alice@example.com")
	fake.allow(env.alice, "bob@example.com")
	_, b := env.pair(t)
	thread := linked_thread(env.alice)
	fn := sl.NewBuiltin("test", nil)
	call := func(f func(*sl.Thread, *sl.Builtin, sl.Tuple, []sl.Tuple) (sl.Value, error), args sl.Tuple, kwargs ...sl.Tuple) sl.Value {
		t.Helper()
		value, err := f(thread, fn, args, kwargs)
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
	object := func(pairs ...string) *sl.Dict {
		d := sl.NewDict(len(pairs) / 2)
		for i := 0; i+1 < len(pairs); i += 2 {
			d.SetKey(sl.String(pairs[i]), sl.String(pairs[i+1]))
		}
		return d
	}
	conversation := sl.String("xmpp:bob@example.com")

	created := sl_decode(call(api_account_object_create, sl.Tuple{sl.String("x1"), object("conversation", "xmpp:bob@example.com", "content", "From Mochi")}, sl.Tuple{sl.String("key"), sl.String("chat|k1")})).(map[string]any)
	if created["id"] != "chat|k1" {
		t.Errorf("created = %v", created)
	}
	got := b.expect(t, "THE POINT: chat's message at bob's client", "From Mochi")
	if !strings.Contains(got, `from="alice@example.com/mochi"`) || !strings.Contains(got, `id="chat|k1"`) {
		t.Errorf("message = %s", got)
	}
	call(api_account_object_update, sl.Tuple{sl.String("x1"), sl.String("chat|k1"), object("conversation", "xmpp:bob@example.com", "content", "From Mochi, corrected")})
	b.expect(t, "the correction", `urn:xmpp:message-correct:0`, "corrected")
	call(api_account_object_delete, sl.Tuple{sl.String("x1"), sl.String("chat|k1")}, sl.Tuple{sl.String("conversation"), conversation})
	b.expect(t, "the withdrawal, with the text for clients that cannot apply it", "urn:xmpp:message-retract:1", `id="chat|k1"`, "urn:xmpp:fallback:0", `for="urn:xmpp:message-retract:1"`, "retracted a previous message")

	call(api_account_typing, sl.Tuple{sl.String("x1"), conversation})
	b.expect(t, "typing", "<composing")
	b.expect(t, "the pause after it", "<paused")

	b.send(t, `<message xmlns="jabber:client" to="alice@example.com" type="chat" id="b1"><body>Read me</body><markable xmlns="urn:xmpp:chat-markers:0"/></message>`)
	env.log.find(t, "message", func(e map[string]any) bool { return e["account"] == "x1" && e["id"] == "b1" })
	call(api_account_read, sl.Tuple{sl.String("x1"), conversation, sl.String("other")})
	b.silent(t, "a marker for a message that did not ask for one", "<displayed")
	call(api_account_read, sl.Tuple{sl.String("x1"), conversation, sl.String("b1")})
	b.expect(t, "THE POINT: the read marker", "<displayed", `id="b1"`)

	made := sl_decode(call(api_account_room_create, sl.Tuple{sl.String("x1"), sl.NewList([]sl.Value{sl.String("Bob@Example.com")})})).(map[string]any)
	if made["conversation"] != "xmpp:bob@example.com" || made["room"] != false {
		t.Errorf("one-to-one = %v", made)
	}
	files := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "image/png")
		w.Write([]byte("png bytes"))
	}))
	defer files.Close()
	fetched := sl_decode(call(api_account_media, sl.Tuple{sl.String("x1"), sl.String(files.URL + "/a.png")})).(map[string]any)
	if fetched["status"] != int64(200) || string(repository_bytes(fetched["data"])) != "png bytes" {
		t.Errorf("THE POINT: fetched = %v", fetched)
	}

	// Presence: Mochi's own sessions show the user while they are in Mochi
	// and share it, to contacts who may see it.
	xmpp_roster_save(&xmpp_account{user: env.alice, id: "x1"}, &xmpp_item{address: "bob@example.com", subscription: "from", listed: true})
	xmpp_roster_save(&xmpp_account{user: env.bob, id: "x2"}, &xmpp_item{address: "alice@example.com", subscription: "to", listed: true})
	presence_connect(env.alice.UID, "web1", "", "web", "")
	b.expect(t, "THE POINT: Mochi's own sessions online", "<presence", `from="alice@example.com/mochi"`, "http://jabber.org/protocol/caps")
	call(api_account_presence, sl.Tuple{sl.String("x1"), sl.False})
	b.expect(t, "THE POINT: unavailable once not shared", "<presence", `from="alice@example.com/mochi"`, `type="unavailable"`)
	presence_disconnect(env.alice.UID, "web1")
}

// TestXMPPRosterAPI: people adds a contact - its request sent, or the other's
// approved - and removes one, ending both ways; the list shows each state.
func TestXMPPRosterAPI(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	_, b := env.pair(t)
	app := create_external_app("people1")
	permission_grant(env.alice, app.id, "roster/read")
	permission_grant(env.alice, app.id, "roster/write")
	thread := create_test_thread(env.alice, app)
	fn := sl.NewBuiltin("test", nil)
	list := func() map[string]any {
		t.Helper()
		value, err := api_account_roster_list(thread, fn, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		return sl_decode(value).(map[string]any)
	}
	if accounts := list()["accounts"].([]any); len(accounts) != 1 || accounts[0].(map[string]any)["address"] != "alice@example.com" {
		t.Errorf("accounts = %v", accounts)
	}
	if _, err := api_account_roster_add(thread, fn, sl.Tuple{sl.String("x1"), sl.String("xmpp:bob@example.com"), sl.String("Bob")}, nil); err != nil {
		t.Fatal(err)
	}
	b.expect(t, "THE POINT: the request people sent", `type="subscribe"`, `from="alice@example.com"`)
	items := list()["items"].([]any)
	if len(items) != 1 || items[0].(map[string]any)["ask"] != true || items[0].(map[string]any)["name"] != "Bob" {
		t.Errorf("items = %v", items)
	}
	if _, err := api_account_roster_remove(thread, fn, sl.Tuple{sl.String("x1"), sl.String("bob@example.com")}, nil); err != nil {
		t.Fatal(err)
	}
	b.expect(t, "the request withdrawn", `type="unsubscribe"`, `from="alice@example.com"`)
	if items := list()["items"].([]any); len(items) != 0 {
		t.Errorf("items after removal = %v", items)
	}
	other := create_external_app("other1")
	if _, err := api_account_roster_list(create_test_thread(env.alice, other), fn, nil, nil); err == nil {
		t.Error("an app without the permission read the roster")
	}
}

// TestXMPPClientQuietWhileClosing: a client of a user closing their account
// stays connected and keeps what it reads, but sends no one anything, as the
// user's Matrix clients do. Closing tells the contacts it is unavailable, once
// any stanza of its being taken is done with; its messages, and its requests
// of others, are refused; its presence goes nowhere; publishing and removing
// a contact are refused; and the requests its own account and the server
// answer are answered, but for an upload slot. Once the closing is
// cancelled, the last presence the client sent, while closing too, is shown
// again, a message to the account finds it, and its next presence goes out
// as any does.
func TestXMPPClientQuietWhileClosing(t *testing.T) {
	env := create_xmpp_server_env(t)
	fake := env.apps(t)
	fake.allow(env.alice, "bob@example.com")
	fake.allow(env.bob, "alice@example.com")
	// The test's users table predates the purge timestamp a closing sets.
	db_open("db/users.db").exec("alter table users add column purge integer not null default 0")
	env.both()
	a, b := env.pair(t)
	from := `from="` + a.full.String() + `"`
	b.expect(t, "CONTROL: alice's client available to bob", "<presence", from)
	a.send(t, `<message xmlns="jabber:client" to="bob@example.com" type="chat" id="q1"><body>Before closing</body></message>`)
	b.expect(t, "CONTROL: before closing, alice's message reaches bob", "Before closing")
	a.send(t, `<iq xmlns="jabber:client" type="get" id="q0" to="example.com"><request xmlns="urn:xmpp:http:upload:0" filename="a.png" size="10" content-type="image/png"/></iq>`)
	a.expect(t, "CONTROL: before closing, an upload slot given", `id="q0"`, `type="result"`, "<slot")

	// The test holds the client's hold, as the closing does while it tells
	// the contacts: a stanza the client sends meanwhile waits for it.
	r := xmpp_resource_get("alice@example.com", a.full.Resourcepart())
	if r == nil {
		t.Fatal("alice's client is not bound")
	}
	var held sync.Once
	release := func() { held.Do(r.taking.Unlock) }
	r.taking.Lock()
	t.Cleanup(release)
	a.send(t, `<presence xmlns="jabber:client"><status>Racing</status></presence>`)
	b.silent(t, "THE POINT: a stanza was taken while the client's hold was held", "Racing")
	closed := make(chan error, 1)
	go func() {
		_, err := user_close(env.alice, "")
		closed <- err
	}()
	wait(t, "the account closing", func() bool { return user_quiet_now(env.alice.UID) })
	b.silent(t, "THE POINT: the closing told bob the client was gone while a stanza of its was being taken", from, `type="unavailable"`)
	release()
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	b.expect(t, "THE POINT: closing tells bob alice's client is unavailable", "<presence", from, `type="unavailable"`)
	b.silent(t, "THE POINT: presence sent as the user closed reached bob", "Racing")
	if xmpp_resource_get("alice@example.com", a.full.Resourcepart()) == nil {
		t.Fatal("CONTROL: closing ended alice's client")
	}

	a.send(t, `<message xmlns="jabber:client" to="bob@example.com" type="chat" id="q2"><body>After closing</body></message>`)
	b.silent(t, "THE POINT: a closing user's message reached bob", "After closing")
	a.expect(t, "THE POINT: a closing user's message refused", `id="q2"`, `type="error"`, "<forbidden")

	a.send(t, `<presence xmlns="jabber:client"><status>Still here</status></presence>`)
	a.send(t, `<presence xmlns="jabber:client" to="bob@example.com"><status>Directed</status></presence>`)
	b.silent(t, "THE POINT: a closing user's presence reached bob", "Still here")
	b.silent(t, "THE POINT: a closing user's directed presence reached bob", "Directed")
	a.silent(t, "THE POINT: a closing user's presence was answered", "<presence", `type="error"`)

	a.send(t, `<iq xmlns="jabber:client" type="get" id="q3"><query xmlns="jabber:iq:roster"/></iq>`)
	a.expect(t, "CONTROL: its own roster answered", `id="q3"`, `type="result"`, `jid="bob@example.com"`)
	a.send(t, `<iq xmlns="jabber:client" type="get" id="q4" to="alice@example.com"><ping xmlns="urn:xmpp:ping"/></iq>`)
	a.expect(t, "CONTROL: its own account's ping answered", `id="q4"`, `type="result"`)
	a.send(t, `<iq xmlns="jabber:client" type="get" id="q5" to="example.com"><ping xmlns="urn:xmpp:ping"/></iq>`)
	a.expect(t, "CONTROL: the server's ping answered", `id="q5"`, `type="result"`)
	a.send(t, `<iq xmlns="jabber:client" type="get" id="q6" to="example.com"><request xmlns="urn:xmpp:http:upload:0" filename="a.png" size="10" content-type="image/png"/></iq>`)
	a.expect(t, "THE POINT: an upload slot refused", `id="q6"`, `type="error"`, "<not-allowed")
	a.send(t, `<iq xmlns="jabber:client" type="get" id="q7" to="bob@example.com"><vCard xmlns="vcard-temp"/></iq>`)
	a.expect(t, "THE POINT: a request of someone else refused", `id="q7"`, `type="error"`, "<forbidden")
	a.send(t, `<iq xmlns="jabber:client" type="result" id="q11" to="`+b.full.String()+`"/>`)
	b.silent(t, "THE POINT: a closing user's answer reached bob", `id="q11"`)
	a.send(t, `<iq xmlns="jabber:client" type="set" id="q8"><pubsub xmlns="http://jabber.org/protocol/pubsub"><publish node="urn:xmpp:avatar:metadata"><item id="v1"><metadata xmlns="urn:xmpp:avatar:metadata"/></item></publish></pubsub></iq>`)
	b.silent(t, "THE POINT: a closing user's publication reached bob", "urn:xmpp:avatar:metadata")
	a.expect(t, "THE POINT: publishing refused", `id="q8"`, `type="error"`, "<forbidden")
	a.send(t, `<iq xmlns="jabber:client" type="set" id="q9"><query xmlns="jabber:iq:roster"><item jid="bob@example.com" subscription="remove"/></query></iq>`)
	if got := a.expect(t, "the removal answered", `id="q9"`); !strings.Contains(got, `type="error"`) || !strings.Contains(got, "<forbidden") {
		t.Errorf("THE POINT: removing a contact was not refused: %s", got)
	}
	if xmpp_rows(&xmpp_account{user: env.alice, id: "x1"})["bob@example.com"] == nil {
		t.Error("THE POINT: a closing user removed a contact")
	}
	a.send(t, `<iq xmlns="jabber:client" type="set" id="q10"><query xmlns="jabber:iq:roster"><item jid="bob@example.com" name="Robert"/></query></iq>`)
	a.expect(t, "CONTROL: renaming a contact answered", `id="q10"`, `type="result"`)

	// Cancelled, the client is shown again with the last presence it sent,
	// as one that stays connected, or is resumed, need send none; a message
	// to the account finds it; and its presence is its own to send again.
	b.send(t, `<message xmlns="jabber:client" to="alice@example.com" type="chat" id="q12"><body>While closing</body></message>`)
	a.silent(t, "CONTROL: while closing, a message to the account reached the client", "While closing")
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "http://example.com/_/auth/close/cancel", nil)
	c.Set("mochi_login", user_by_uid(env.alice.UID))
	web_auth_close_cancel(c)
	if w.Code != 200 {
		t.Fatalf("cancel = %d %s", w.Code, w.Body.String())
	}
	b.expect(t, "THE POINT: after cancelling, the client's last presence, sent while closing, reaches bob", "<presence", from, "Still here")
	b.silent(t, "THE POINT: after cancelling, presence sent only to bob while closing was shown to him", "Directed")
	b.send(t, `<message xmlns="jabber:client" to="alice@example.com" type="chat" id="q13"><body>After cancelling</body></message>`)
	a.expect(t, "THE POINT: after cancelling, a message to the account reaches the client", "After cancelling")
	a.send(t, `<presence xmlns="jabber:client"><status>Back</status></presence>`)
	b.expect(t, "CONTROL: after cancelling, the client's next presence reaches bob", "<presence", from, "Back")
}

// TestXMPPClosureCancelledAsItCloses: a cancel landing while the account is
// being closed waits for the closing to be done with, so the user ends
// active with their client shown, not active with the closing's quieting
// carried on after the cancel.
func TestXMPPClosureCancelledAsItCloses(t *testing.T) {
	env := create_xmpp_server_env(t)
	fake := env.apps(t)
	fake.allow(env.alice, "bob@example.com")
	fake.allow(env.bob, "alice@example.com")
	// The test's users table predates the purge timestamp a closing sets.
	db_open("db/users.db").exec("alter table users add column purge integer not null default 0")
	env.both()
	a, b := env.pair(t)
	from := `from="` + a.full.String() + `"`
	b.expect(t, "CONTROL: alice's client available to bob", "<presence", from)
	a.send(t, `<presence xmlns="jabber:client"><status>Before</status></presence>`)
	b.expect(t, "CONTROL: alice's presence reaches bob", "<presence", from, "Before")

	// The test holds the client's hold, so the closing waits as it quiets
	// the client, its status written.
	r := xmpp_resource_get("alice@example.com", a.full.Resourcepart())
	if r == nil {
		t.Fatal("alice's client is not bound")
	}
	var held sync.Once
	release := func() { held.Do(r.taking.Unlock) }
	r.taking.Lock()
	t.Cleanup(release)
	closed := make(chan error, 1)
	go func() {
		_, err := user_close(env.alice, "")
		closed <- err
	}()
	wait(t, "the account closing", func() bool { return user_quiet_now(env.alice.UID) })
	cancelled := make(chan int, 1)
	go func() {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "http://example.com/_/auth/close/cancel", nil)
		c.Set("mochi_login", user_by_uid(env.alice.UID))
		web_auth_close_cancel(c)
		cancelled <- w.Code
	}()
	time.Sleep(300 * time.Millisecond)
	if !user_quiet_now(env.alice.UID) {
		t.Error("THE POINT: the cancel took effect while the account was part way through closing")
	}
	release()
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	if code := <-cancelled; code != 200 {
		t.Fatalf("cancel = %d", code)
	}
	if user_quiet_now(env.alice.UID) {
		t.Fatal("CONTROL: the cancel left the account closing")
	}
	r.lock.Lock()
	available := r.available
	r.lock.Unlock()
	if !available {
		t.Error("THE POINT: the cancelled closing left the client unavailable")
	}
	wait(t, "THE POINT: the client's presence shown to bob again", func() bool { return len(b.heard("<presence", from, "Before")) > 1 })
}

// TestXMPPClientUnavailableWhileClosing: a client of a closing user that says
// it is unavailable before the closing is cancelled is not shown again by the
// cancel, whatever it sent before: the last it said was that it was gone.
func TestXMPPClientUnavailableWhileClosing(t *testing.T) {
	env := create_xmpp_server_env(t)
	fake := env.apps(t)
	fake.allow(env.alice, "bob@example.com")
	fake.allow(env.bob, "alice@example.com")
	// The test's users table predates the purge timestamp a closing sets.
	db_open("db/users.db").exec("alter table users add column purge integer not null default 0")
	env.both()
	a, b := env.pair(t)
	from := `from="` + a.full.String() + `"`
	b.expect(t, "CONTROL: alice's client available to bob", "<presence", from)
	if _, err := user_close(env.alice, ""); err != nil {
		t.Fatal(err)
	}
	b.expect(t, "CONTROL: closing tells bob alice's client is unavailable", "<presence", from, `type="unavailable"`)
	a.send(t, `<presence xmlns="jabber:client"><status>Away now</status></presence>`)
	a.send(t, `<presence xmlns="jabber:client" type="unavailable"/>`)
	// Its stanzas are taken in turn: the answer to the ping is sent once the
	// presence before it is taken.
	a.send(t, `<iq xmlns="jabber:client" type="get" id="u1" to="example.com"><ping xmlns="urn:xmpp:ping"/></iq>`)
	a.expect(t, "CONTROL: the ping after the presence answered", `id="u1"`, `type="result"`)

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "http://example.com/_/auth/close/cancel", nil)
	c.Set("mochi_login", user_by_uid(env.alice.UID))
	web_auth_close_cancel(c)
	if w.Code != 200 {
		t.Fatalf("cancel = %d %s", w.Code, w.Body.String())
	}
	b.silent(t, "THE POINT: after cancelling, a client that said while closing it was unavailable was shown to bob", "<presence", from, "Away now")
	r := xmpp_resource_get("alice@example.com", a.full.Resourcepart())
	if r == nil {
		t.Fatal("CONTROL: alice's client is no longer bound")
	}
	r.lock.Lock()
	available := r.available
	r.lock.Unlock()
	if available {
		t.Error("THE POINT: after cancelling, a client that said while closing it was unavailable is available")
	}
}

// TestXMPPReappearEnded: a client that ends while the closing's cancel waits
// for its hold is not shown again by the cancel: nothing would take the
// presence away again.
func TestXMPPReappearEnded(t *testing.T) {
	env := create_xmpp_server_env(t)
	fake := env.apps(t)
	fake.allow(env.alice, "bob@example.com")
	fake.allow(env.bob, "alice@example.com")
	// The test's users table predates the purge timestamp a closing sets.
	db_open("db/users.db").exec("alter table users add column purge integer not null default 0")
	env.both()
	a, b := env.pair(t)
	from := `from="` + a.full.String() + `"`
	b.expect(t, "CONTROL: alice's client available to bob", "<presence", from)
	if _, err := user_close(env.alice, ""); err != nil {
		t.Fatal(err)
	}
	b.expect(t, "CONTROL: closing tells bob alice's client is unavailable", "<presence", from, `type="unavailable"`)
	r := xmpp_resource_get("alice@example.com", a.full.Resourcepart())
	if r == nil {
		t.Fatal("alice's client is not bound")
	}
	told := len(b.heard("<presence", from))

	// The cancel waits for the client's hold, which the test holds while the
	// client ends.
	var held sync.Once
	release := func() { held.Do(r.taking.Unlock) }
	r.taking.Lock()
	t.Cleanup(release)
	cancelled := make(chan int, 1)
	go func() {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "http://example.com/_/auth/close/cancel", nil)
		c.Set("mochi_login", user_by_uid(env.alice.UID))
		web_auth_close_cancel(c)
		cancelled <- w.Code
	}()
	wait(t, "CONTROL: the closing cancelled", func() bool { return !user_quiet_now(env.alice.UID) })
	time.Sleep(200 * time.Millisecond)
	r.end("")
	release()
	if code := <-cancelled; code != 200 {
		t.Fatalf("cancel = %d", code)
	}
	time.Sleep(300 * time.Millisecond)
	if heard := b.heard("<presence", from); len(heard) != told {
		t.Errorf("THE POINT: the cancel told bob of a client that had ended: %v", heard[told:])
	}
	r.lock.Lock()
	available := r.available
	r.lock.Unlock()
	if available {
		t.Error("THE POINT: the cancel made a client that had ended available")
	}
}

// TestXMPPUnavailableBeforeQuiet: a client that says it is unavailable once
// its user is closing, before the closing has quieted it, is told gone as it
// said, and not withheld to be shown again.
func TestXMPPUnavailableBeforeQuiet(t *testing.T) {
	env := create_xmpp_server_env(t)
	fake := env.apps(t)
	fake.allow(env.alice, "bob@example.com")
	fake.allow(env.bob, "alice@example.com")
	env.both()
	a, b := env.pair(t)
	from := `from="` + a.full.String() + `"`
	b.expect(t, "CONTROL: alice's client available to bob", "<presence", from)
	db_open("db/users.db").exec("update users set status='closing' where uid=?", env.alice.UID)
	a.send(t, `<presence xmlns="jabber:client" type="unavailable"/>`)
	a.send(t, `<iq xmlns="jabber:client" type="get" id="u1" to="example.com"><ping xmlns="urn:xmpp:ping"/></iq>`)
	a.expect(t, "CONTROL: the ping after the presence answered", `id="u1"`, `type="result"`)
	b.expect(t, "THE POINT: bob told alice's client is gone, as it said", "<presence", from, `type="unavailable"`)
	xmpp_quiet(env.alice.UID)
	r := xmpp_resource_get("alice@example.com", a.full.Resourcepart())
	if r == nil {
		t.Fatal("alice's client is not bound")
	}
	r.lock.Lock()
	withheld := r.withheld
	r.lock.Unlock()
	if withheld {
		t.Error("THE POINT: a client that said it was gone is withheld, to be shown again")
	}
}

// TestXMPPProbesQuiet: a hosted account's asking its contacts for their
// presence stops once its user is quiet, read as it asks, as an arriving
// client's asking, set going by presence taken before the closing, would
// otherwise go on after it.
func TestXMPPProbesQuiet(t *testing.T) {
	env := create_xmpp_server_env(t)
	remote := env.remote(t, "remote.test")
	a := &xmpp_account{user: env.alice, id: "x1", address: mustjid("alice@example.com")}
	xmpp_roster_save(a, &xmpp_item{address: "carol@remote.test", subscription: "to", listed: true})
	probes := func() int { return len(remote.heard(`type="probe"`, `to="carol@remote.test"`)) }

	xmpp_probes(a, nil)
	wait(t, "CONTROL: carol's server asked for her presence", func() bool { return probes() == 1 })
	db_open("db/users.db").exec("update users set status='closing' where uid=?", env.alice.UID)
	xmpp_probes(a, nil)
	time.Sleep(300 * time.Millisecond)
	if probes() != 1 {
		t.Errorf("THE POINT: a closing user asked carol's server for her presence: %d probes", probes())
	}
}

// TestXMPPArrivalOneAtATime: a client coming online again and again while
// what it should know waits for it to take what it was sent is given it one
// arrival at a time: carol's server is asked for her presence once for the
// arrival under way and once more for all those meanwhile, not once for
// each; and once the arrival ends, the next is given it.
func TestXMPPArrivalOneAtATime(t *testing.T) {
	env := create_xmpp_server_env(t)
	remote := env.remote(t, "remote.test")
	a := &xmpp_account{user: env.alice, id: "x1", address: mustjid("alice@example.com")}
	xmpp_roster_save(a, &xmpp_item{address: "carol@remote.test", subscription: "to", listed: true})
	probes := func() int { return len(remote.heard(`type="probe"`, `to="carol@remote.test"`)) }
	r := xmpp_resource_new(env.alice, "x1", a.address, mustjid("alice@example.com/phone"))
	// The client has left as many stanzas unacknowledged as it may.
	r.lock.Lock()
	r.available = true
	r.unacked = make([]xmpp_queued, xmpp_backlog_maximum)
	r.lock.Unlock()
	for range 50 {
		xmpp_arrived(a, r)
	}
	time.Sleep(200 * time.Millisecond)
	if n := probes(); n != 0 {
		t.Fatalf("CONTROL: carol asked %d times while the client took nothing", n)
	}
	r.lock.Lock()
	r.unacked = nil
	r.lock.Unlock()
	for range 100 {
		r.drain()
		time.Sleep(5 * time.Millisecond)
	}
	wait(t, "THE POINT: carol asked once more, for the arrivals while one waited", func() bool { return probes() >= 2 })
	time.Sleep(300 * time.Millisecond)
	if n := probes(); n != 2 {
		t.Errorf("THE POINT: fifty arrivals while one waited asked carol %d times, want twice", n)
	}
	xmpp_arrived(a, r)
	wait(t, "THE POINT: an arrival after the last ended asks carol again", func() bool { return probes() == 3 })
}

// TestXMPPPresenceCoalesced: a client changing its presence again and again
// has its contacts sent it at once the first time, then no oftener than
// xmpp_presence_interval, the last carrying the presence it came to; and its
// contacts' presence is asked for it once, however often it comes online
// again within xmpp_probe_interval.
func TestXMPPPresenceCoalesced(t *testing.T) {
	env := create_xmpp_server_env(t)
	remote := env.remote(t, "remote.test")
	xmpp_presence_interval, xmpp_probe_interval = 2*time.Second, time.Minute
	a := &xmpp_account{user: env.alice, id: "x1", address: mustjid("alice@example.com")}
	xmpp_roster_save(a, &xmpp_item{address: "carol@remote.test", subscription: "both", listed: true})
	c, err := env.connect(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "")
	if err != nil {
		t.Fatal(err)
	}
	sent := func() []string {
		return remote.heard("<presence", `to="carol@remote.test"`, `from="`+c.full.String()+`"`)
	}
	probes := func() int { return len(remote.heard(`type="probe"`, `to="carol@remote.test"`)) }
	c.online(t)
	wait(t, "CONTROL: alice's presence at carol's server", func() bool { return len(sent()) == 1 })
	wait(t, "CONTROL: carol's presence asked for", func() bool { return probes() == 1 })
	for n := range 10 {
		c.send(t, `<presence xmlns="jabber:client" type="unavailable"/>`)
		c.send(t, `<presence xmlns="jabber:client"><status>Round `+itoa(n)+`</status></presence>`)
	}
	c.send(t, `<presence xmlns="jabber:client"><show>away</show><status>Last</status></presence>`)
	wait(t, "THE POINT: alice's last presence at carol's server", func() bool {
		heard := sent()
		return strings.Contains(heard[len(heard)-1], "Last")
	})
	time.Sleep(xmpp_presence_interval + 500*time.Millisecond)
	heard := sent()
	if len(heard) > 3 {
		t.Errorf("THE POINT: twenty-one changes of alice's presence sent carol's server %d presences, want at most three", len(heard))
	}
	if last := heard[len(heard)-1]; !strings.Contains(last, "Last") || !strings.Contains(last, "<show>away</show>") || strings.Contains(last, `type="unavailable"`) {
		t.Errorf("THE POINT: the last presence carol's server was sent is not the one alice came to: %s", last)
	}
	if n := probes(); n != 1 {
		t.Errorf("THE POINT: alice's client coming online ten times in a minute asked carol's presence %d times, want once", n)
	}
}

// TestXMPPProbeKeptAcrossConnections: a client signing in afresh within
// xmpp_probe_interval does not have its contacts' presence asked again,
// though its connection is new; another client of the account, or the same
// one once the interval has passed, does.
func TestXMPPProbeKeptAcrossConnections(t *testing.T) {
	saved := xmpp_probe_interval
	xmpp_probe_interval = time.Minute
	xmpp_probed_lock.Lock()
	xmpp_probed = map[string]time.Time{}
	xmpp_probed_lock.Unlock()
	t.Cleanup(func() { xmpp_probe_interval = saved })
	alice := &User{UID: "u-probe"}
	address := mustjid("alice@example.com")
	connect := func(resource string) *xmpp_resource {
		return xmpp_resource_new(alice, "x1", address, mustjid("alice@example.com/"+resource))
	}
	if !connect("Phone").probe() {
		t.Fatal("CONTROL: a client's first coming online did not ask its contacts' presence")
	}
	if connect("Phone").probe() {
		t.Error("THE POINT: the same client signing in afresh asked its contacts' presence again within the interval")
	}
	if !connect("Laptop").probe() {
		t.Error("another client of the account did not ask its contacts' presence")
	}
	xmpp_probe_interval = 0
	if !connect("Phone").probe() {
		t.Error("the client did not ask again once the interval had passed")
	}
}

// TestXMPPShareInTurn: a hosted XMPP account's showing of the user's
// presence, changed by an app, is told in turn with the other tellings of
// the user's presence to XMPP, so the last to run reads what the state came
// to.
func TestXMPPShareInTurn(t *testing.T) {
	env := create_xmpp_server_env(t)
	b := env.bob_online(t)
	xmpp_roster_save(&xmpp_account{user: env.alice, id: "x1"}, &xmpp_item{address: "bob@example.com", subscription: "from", listed: true})
	xmpp_roster_save(&xmpp_account{user: env.bob, id: "x2"}, &xmpp_item{address: "alice@example.com", subscription: "to", listed: true})
	presence_connect(env.alice.UID, "web1", "", "web", "")
	t.Cleanup(func() { presence_disconnect(env.alice.UID, "web1") })
	b.expect(t, "CONTROL: Mochi's own sessions shown to bob", "<presence", `from="alice@example.com/mochi"`)

	// A telling of alice's presence to XMPP is under way.
	value, _ := presence_order.LoadOrStore(env.alice.UID+" chat", &sync.Mutex{})
	telling := value.(*sync.Mutex)
	var held sync.Once
	release := func() { held.Do(telling.Unlock) }
	telling.Lock()
	t.Cleanup(release)
	xmpp_hosted_share(&xmpp_account{user: env.alice, id: "x1", address: mustjid("alice@example.com")}, false)
	b.silent(t, "THE POINT: the sharing changed was told while another telling was under way", `from="alice@example.com/mochi"`, `type="unavailable"`)
	release()
	b.expect(t, "CONTROL: the sharing changed told once the other is done", "<presence", `from="alice@example.com/mochi"`, `type="unavailable"`)
}

// closure_cancelled has a user signed in again cancel their account's
// closing, as the reactivation interstitial does, and answers the status.
func closure_cancelled(uid string) int {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "http://example.com/_/auth/close/cancel", nil)
	c.Set("mochi_login", user_by_uid(uid))
	web_auth_close_cancel(c)
	return w.Code
}

// TestXMPPClientEndedWhileSuspended: a suspended user is quiet as a closing
// one is, and signed out of XMPP. Suspending tells their contacts that their
// client still connected is unavailable, as are Mochi's own sessions, and
// ends the client, so no one holding its stream goes on reading what the
// account keeps; one signed in before the suspension cannot bind after it,
// and none signs in while it lasts. Lifting the suspension shows Mochi's own
// sessions again and lets a client sign in. A user closing as well, whose
// client the closing kept, has it ended too, and stays quiet until the
// closing is cancelled.
func TestXMPPClientEndedWhileSuspended(t *testing.T) {
	env := create_xmpp_server_env(t)
	fake := env.apps(t)
	fake.allow(env.alice, "bob@example.com")
	fake.allow(env.bob, "alice@example.com")
	// The test's users table predates the purge timestamp a closing sets.
	db_open("db/users.db").exec("alter table users add column purge integer not null default 0")
	env.both()
	phone := env.mint(t, env.alice, "x1", "Phone")
	b := env.bob_online(t)
	a := env.raw(t, "alice@example.com", phone, "phone")
	a.send(`<presence xmlns="jabber:client"/>`)
	from := `from="` + a.full + `"`
	mochi := `from="alice@example.com/mochi"`
	b.expect(t, "CONTROL: alice's client available to bob", "<presence", from)
	presence_connect(env.alice.UID, "web1", "", "web", "")
	t.Cleanup(func() { presence_disconnect(env.alice.UID, "web1") })
	b.expect(t, "CONTROL: Mochi's own sessions shown to bob", "<presence", mochi)
	late := env.signed(t, "alice@example.com", phone)

	user_suspend(env.alice.UID)
	if s := late.step(t, `<iq xmlns="jabber:client" type="set" id="b1"><bind xmlns="urn:ietf:params:xml:ns:xmpp-bind"><resource>late</resource></bind></iq>`); !strings.Contains(s.text(s.space), "<not-authorized") {
		t.Errorf("THE POINT: a client signed in before the suspension bound after it: %s", s.text(s.space))
	}
	if xmpp_resource_get("alice@example.com", "late") != nil {
		t.Error("THE POINT: a resource bound after the suspension stayed bound")
	}
	b.expect(t, "THE POINT: suspending tells bob alice's client is unavailable", "<presence", from, `type="unavailable"`)
	b.expect(t, "THE POINT: suspending tells bob Mochi's own sessions are unavailable", "<presence", mochi, `type="unavailable"`)
	a.expect(t, "THE POINT: suspending ends alice's client", "<not-authorized")
	wait(t, "THE POINT: the suspended user's client no longer bound", func() bool { return xmpp_resource_get("alice@example.com", "phone") == nil })
	if _, err := env.connect(t, "alice@example.com", phone, ""); err == nil || !strings.Contains(err.Error(), "not-authorized") {
		t.Errorf("a suspended user's client signed in: %v", err)
	}
	rate_limit_login.reset(rate_limit_password_key("127.0.0.1", "example.com"))

	user_activate(env.alice.UID)
	wait(t, "THE POINT: lifting the suspension shows bob Mochi's own sessions again", func() bool { return len(b.heard("<presence", mochi)) > 2 })
	again := env.raw(t, "alice@example.com", phone, "tablet")
	again.send(`<presence xmlns="jabber:client"><status>Back</status></presence>`)
	from = `from="` + again.full + `"`
	b.expect(t, "CONTROL: a client signs in once the suspension is lifted", "<presence", from, "Back")

	// Closing and suspended, the user is quiet until both are lifted.
	if _, err := user_close(env.alice, ""); err != nil {
		t.Fatal(err)
	}
	wait(t, "CONTROL: closing tells bob alice's client is unavailable", func() bool { return len(b.heard("<presence", from, `type="unavailable"`)) == 1 })
	wait(t, "CONTROL: closing tells bob Mochi's own sessions are unavailable", func() bool { return len(b.heard("<presence", mochi, `type="unavailable"`)) == 2 })
	shown := len(b.heard("<presence", mochi))
	user_suspend(env.alice.UID)
	again.expect(t, "THE POINT: suspending a closing user ends the client the closing kept", "<not-authorized")
	user_activate(env.alice.UID)
	// The tellings the activation set going are done, and what they sent bob
	// has reached him before the answer to a ping sent after.
	presence_settle()
	b.send(t, `<iq xmlns="jabber:client" type="get" id="s1" to="example.com"><ping xmlns="urn:xmpp:ping"/></iq>`)
	b.expect(t, "the ping answered", `id="s1"`, `type="result"`)
	if heard := b.heard("<presence", mochi); len(heard) != shown {
		t.Errorf("THE POINT: lifting the suspension of a user still closing showed bob Mochi's own sessions: %v", heard[shown:])
	}
	if code := closure_cancelled(env.alice.UID); code != 200 {
		t.Fatalf("cancel = %d", code)
	}
	wait(t, "THE POINT: cancelling the closing as well shows bob Mochi's own sessions again", func() bool { return len(b.heard("<presence", mochi)) > shown })
}

// TestXMPPClientRoomsAfterQuiet: a client in a room as its user closes their
// account is taken out of it, and put back once the closing is cancelled: the
// room lists it again, gives it what was said there meanwhile and not what it
// had before, and the room's messages reach it again. A room the client
// leaves while closing is not joined again, nor is any where the client says
// it is gone, while closing or before it is shown again.
func TestXMPPClientRoomsAfterQuiet(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	// The test's users table predates the purge timestamp a closing sets.
	db_open("db/users.db").exec("alter table users add column purge integer not null default 0")
	owner := env.raw(t, "bob@example.com", env.mint(t, env.bob, "x2", "Phone"), "phone")
	client := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "phone")
	room := "club@rooms.example.com"
	owner.send(`<presence xmlns="jabber:client" to="` + room + `/Bob"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	owner.expect(t, "the room made", `code="201"`)
	xmpp_configure(t, owner, room, "c1", "muc#roomconfig_roomname", "Club", "muc#roomconfig_persistentroom", "1")
	in := func() bool {
		c := conference_of(room)
		c.lock.Lock()
		defer c.lock.Unlock()
		_, in := c.occupants["Alice"]
		return in
	}
	join := func() {
		client.send(`<presence xmlns="jabber:client" to="` + room + `/Alice"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
		wait(t, "CONTROL: alice's client in the room", in)
	}
	closing := func() {
		if _, err := user_close(env.alice, ""); err != nil {
			t.Fatal(err)
		}
		wait(t, "CONTROL: closing takes alice's client out of the room", func() bool { return !in() })
	}
	cancel := func() {
		if code := closure_cancelled(env.alice.UID); code != 200 {
			t.Fatalf("cancel = %d", code)
		}
	}
	// Each of the client's stanzas is taken in turn: the answer to a ping
	// is sent once those before it are taken.
	pings := 0
	taken := func() {
		pings++
		id := "p" + strconv.Itoa(pings)
		client.send(`<iq xmlns="jabber:client" type="get" id="` + id + `" to="example.com"><ping xmlns="urn:xmpp:ping"/></iq>`)
		client.expect(t, "the stanzas before the ping taken", `id="`+id+`"`, `type="result"`)
	}
	said := func(id string, body string) {
		owner.send(`<message xmlns="jabber:client" to="` + room + `" type="groupchat" id="` + id + `"><body>` + body + `</body></message>`)
		owner.expect(t, "the room's echo of "+body, body)
	}
	client.send(`<presence xmlns="jabber:client"/>`)
	join()
	said("g1", "Before closing")
	client.expect(t, "CONTROL: the room's message reaches alice's client", "Before closing")
	// The history asked for on joining again is by the second.
	time.Sleep(1100 * time.Millisecond)

	closing()
	said("g2", "While closing")
	client.silent(t, "CONTROL: while closing, the room's message reached alice's client", "While closing")
	cancel()
	wait(t, "THE POINT: cancelling puts alice's client back in the room", in)
	client.expect(t, "THE POINT: alice's client is given what the room said while it was out", "While closing")
	if heard := client.heard("Before closing"); len(heard) != 1 {
		t.Errorf("THE POINT: alice's client was given again what it had before closing: %v", heard)
	}
	said("g3", "After cancelling")
	client.expect(t, "THE POINT: the room's messages reach alice's client again", "After cancelling")

	// Left while closing, the room is not joined again.
	closing()
	client.send(`<presence xmlns="jabber:client" to="` + room + `/Alice" type="unavailable"/>`)
	taken()
	cancel()
	time.Sleep(300 * time.Millisecond)
	if in() {
		t.Error("THE POINT: a room alice's client left while closing was joined again")
	}

	// Gone while closing, the client is put back in no room.
	join()
	closing()
	client.send(`<presence xmlns="jabber:client" type="unavailable"/>`)
	taken()
	cancel()
	time.Sleep(300 * time.Millisecond)
	if in() {
		t.Error("THE POINT: a client that said it was gone while closing was put back in its room")
	}

	// Gone once the closing is cancelled, before it is shown again, it is put
	// back in no room either.
	join()
	closing()
	db_open("db/users.db").exec("update users set status='active', purge=0 where uid=?", env.alice.UID)
	client.send(`<presence xmlns="jabber:client" type="unavailable"/>`)
	taken()
	xmpp_reappear(env.alice.UID)
	time.Sleep(300 * time.Millisecond)
	if in() {
		t.Error("THE POINT: a client that said it was gone before it was shown again was put back in its room")
	}

	// Left once the closing is cancelled, before the client is put back, the
	// room is not joined again either.
	join()
	closing()
	db_open("db/users.db").exec("update users set status='active', purge=0 where uid=?", env.alice.UID)
	client.send(`<presence xmlns="jabber:client" to="` + room + `/Alice" type="unavailable"/>`)
	taken()
	xmpp_reappear(env.alice.UID)
	time.Sleep(300 * time.Millisecond)
	if in() {
		t.Error("THE POINT: a room alice's client left before it was put back was joined again")
	}
}

// TestXMPPClientRoomMessageBeforeJoinAnswer: a room's message decided once
// the room has taken a client in reaches the client though it comes before
// the room's word on the join, which puts the client in the room: the room
// sends what it decides on each stanza once it has decided, the join's
// answer on the joiner's stream and the message on its sender's, so the
// message can overtake the answer.
func TestXMPPClientRoomMessageBeforeJoinAnswer(t *testing.T) {
	room := "club@rooms.example.com"
	// The room's word on alice's join is held on its way to her client. The
	// hook is set before the server runs and put back once it has stopped;
	// the hold is released before it stops.
	hold := xmpp_rejoin_test_held(t)
	saved := xmpp_presence_reaching
	t.Cleanup(func() { xmpp_presence_reaching = saved })
	xmpp_presence_reaching = func(r *xmpp_resource, s *xmpp_stanza, from jid.JID) {
		if r.address.String() == "alice@example.com" && from.String() == room+"/Alice" && xmpp_room_codes(s)["110"] {
			hold.hold()
		}
	}
	env := create_xmpp_server_env(t)
	t.Cleanup(hold.release)
	env.apps(t)
	owner := env.raw(t, "bob@example.com", env.mint(t, env.bob, "x2", "Phone"), "phone")
	client := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "phone")
	owner.send(`<presence xmlns="jabber:client" to="` + room + `/Bob"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	owner.expect(t, "the room made", `code="201"`)
	xmpp_configure(t, owner, room, "c1", "muc#roomconfig_roomname", "Club")
	client.send(`<presence xmlns="jabber:client"/>`)
	client.send(`<presence xmlns="jabber:client" to="` + room + `/Alice"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	hold.wait(t, "the room's word on alice's join on its way to her client")
	owner.send(`<message xmlns="jabber:client" to="` + room + `" type="groupchat" id="g1"><body>Early</body></message>`)
	// Bob's stanzas are taken in turn, so the room has sent its message to
	// everyone in it once the answer to his ping comes.
	owner.send(`<iq xmlns="jabber:client" type="get" id="p1" to="example.com"><ping xmlns="urn:xmpp:ping"/></iq>`)
	owner.expect(t, "CONTROL: bob's ping answered", `id="p1"`, `type="result"`)
	hold.release()
	client.expect(t, "CONTROL: alice's client told it is in the room", "<presence", `from="`+room+`/Alice"`, `code="110"`)
	client.expect(t, "THE POINT: the room's message that overtook its word on the join reaches alice's client", "Early")
}

// TestXMPPClientJoinsWhileQuiet: a client that signs in while its user is
// closing their account, as their passwords still allow, and joins a room and
// sends someone presence of its own, is in no room and reaches no one
// meanwhile; once the closing is cancelled it is put in the room under the
// nick it asked for, the room's messages reach it, and the presence it sent
// goes out. Presence it sent the room before joining it goes with the join.
func TestXMPPClientJoinsWhileQuiet(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	// The test's users table predates the purge timestamp a closing sets.
	db_open("db/users.db").exec("alter table users add column purge integer not null default 0")
	owner := env.raw(t, "bob@example.com", env.mint(t, env.bob, "x2", "Phone"), "phone")
	password := env.mint(t, env.alice, "x1", "Phone")
	room := "club@rooms.example.com"
	owner.send(`<presence xmlns="jabber:client" to="` + room + `/Bob"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	owner.expect(t, "the room made", `code="201"`)
	xmpp_configure(t, owner, room, "c1", "muc#roomconfig_roomname", "Club", "muc#roomconfig_persistentroom", "1")
	occupant := func(nick string) bool {
		c := conference_of(room)
		c.lock.Lock()
		defer c.lock.Unlock()
		_, in := c.occupants[nick]
		return in
	}
	directed := func() int {
		return len(owner.heard("<presence", `from="alice@example.com/phone"`, `to="bob@example.com/phone"`))
	}
	// What the room shows bob of alice's client, as it takes it in under
	// either nick.
	seated := func() int {
		return len(owner.heard("<presence", `from="`+room+`/Alice"`)) + len(owner.heard("<presence", `from="`+room+`/Other"`))
	}

	if _, err := user_close(env.alice, ""); err != nil {
		t.Fatal(err)
	}
	client := env.raw(t, "alice@example.com", password, "phone")
	client.send(`<presence xmlns="jabber:client"/>`)
	client.send(`<presence xmlns="jabber:client" to="` + room + `/Other"/>`)
	client.send(`<presence xmlns="jabber:client" to="` + room + `/Alice"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	client.send(`<presence xmlns="jabber:client" to="bob@example.com/phone"/>`)
	client.send(`<iq xmlns="jabber:client" type="get" id="p1" to="example.com"><ping xmlns="urn:xmpp:ping"/></iq>`)
	client.expect(t, "the stanzas before the ping taken", `id="p1"`, `type="result"`)
	if n := seated(); n != 0 || occupant("Alice") || occupant("Other") {
		t.Errorf("THE POINT: alice's client joined the room while closing, bob shown it %d times", n)
	}
	if n := directed(); n != 0 {
		t.Errorf("THE POINT: alice's client's presence reached bob %d times while closing", n)
	}

	if code := closure_cancelled(env.alice.UID); code != 200 {
		t.Fatalf("cancel = %d", code)
	}
	wait(t, "THE POINT: cancelling puts alice's client in the room it joined while closing", func() bool { return occupant("Alice") || occupant("Other") })
	owner.send(`<message xmlns="jabber:client" to="` + room + `" type="groupchat" id="g1"><body>After cancelling</body></message>`)
	client.expect(t, "THE POINT: the room's messages reach alice's client", "After cancelling")
	wait(t, "THE POINT: the presence alice's client sent bob while closing goes out", func() bool { return directed() == 1 })
	time.Sleep(300 * time.Millisecond)
	if occupant("Other") || !occupant("Alice") {
		t.Error("THE POINT: the presence alice's client sent the room before joining it took it in under another nick")
	}
}

// TestXMPPClientEndsAsItReturns: a client that ends as it is put back in its
// room once its user's closing is cancelled - its return recorded, its end
// telling the room it is gone before the join is sent - is not left in the
// room; and one ending so as its presence goes back to someone is not left
// shown to them.
func TestXMPPClientEndsAsItReturns(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	// The test's users table predates the purge timestamp a closing sets.
	db_open("db/users.db").exec("alter table users add column purge integer not null default 0")
	owner := env.raw(t, "bob@example.com", env.mint(t, env.bob, "x2", "Phone"), "phone")
	client := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "phone")
	tablet := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Tablet"), "tablet")
	shown := func() []string { return owner.heard("<presence", `from="alice@example.com/tablet"`) }
	tablet.send(`<presence xmlns="jabber:client" to="bob@example.com/phone"/>`)
	wait(t, "CONTROL: alice's tablet's presence reaches bob", func() bool { return len(shown()) == 1 })
	room := "club@rooms.example.com"
	owner.send(`<presence xmlns="jabber:client" to="` + room + `/Bob"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	owner.expect(t, "the room made", `code="201"`)
	xmpp_configure(t, owner, room, "c1", "muc#roomconfig_roomname", "Club", "muc#roomconfig_persistentroom", "1")
	in := func() bool {
		c := conference_of(room)
		c.lock.Lock()
		defer c.lock.Unlock()
		_, in := c.occupants["Alice"]
		return in
	}
	client.send(`<presence xmlns="jabber:client" to="` + room + `/Alice"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	wait(t, "CONTROL: alice's client in the room", in)
	if _, err := user_close(env.alice, ""); err != nil {
		t.Fatal(err)
	}
	wait(t, "CONTROL: closing takes alice's client out of the room", func() bool { return !in() })
	wait(t, "CONTROL: closing tells bob alice's tablet is gone", func() bool {
		heard := shown()
		return len(heard) == 2 && strings.Contains(heard[1], `type="unavailable"`)
	})

	// Each ends once its return is recorded, before it is sent.
	r, other := xmpp_resource_get("alice@example.com", "phone"), xmpp_resource_get("alice@example.com", "tablet")
	if r == nil || other == nil {
		t.Fatal("CONTROL: alice's clients are not bound")
	}
	var lock sync.Mutex
	ended := map[*xmpp_resource]bool{}
	xmpp_returned = func(returning *xmpp_resource) {
		lock.Lock()
		first := !ended[returning]
		ended[returning] = true
		lock.Unlock()
		if first {
			returning.end("")
		}
	}
	t.Cleanup(func() { xmpp_returned = func(*xmpp_resource) {} })
	if code := closure_cancelled(env.alice.UID); code != 200 {
		t.Fatalf("cancel = %d", code)
	}
	wait(t, "CONTROL: alice's clients ended as they were put back", func() bool {
		lock.Lock()
		defer lock.Unlock()
		return ended[r] && ended[other]
	})
	time.Sleep(300 * time.Millisecond)
	if in() {
		t.Error("THE POINT: a client that ended as it was put back in its room was left there")
	}
	if heard := shown(); !strings.Contains(heard[len(heard)-1], `type="unavailable"`) {
		t.Errorf("THE POINT: a client that ended as its presence went back to bob was left shown to him: %v", heard)
	}
}

// TestXMPPClientRoomRejoinAsJoined: a client put back in a room on another
// server, once its user's closing is cancelled, joins it as it did: under
// the nick the room gave it, with the password it gave, and asking for what
// the room said since it was taken out. Someone it sent presence of its own
// is sent it again.
func TestXMPPClientRoomRejoinAsJoined(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	// The test's users table predates the purge timestamp a closing sets.
	db_open("db/users.db").exec("alter table users add column purge integer not null default 0")
	remote := env.remote(t, "remote.test")
	link, valid := remote.link(t, false)
	if valid != "valid" {
		t.Fatalf("the remote's link: %s", valid)
	}
	client := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "phone")
	room := "den@remote.test"
	client.send(`<presence xmlns="jabber:client" to="` + room + `/Alice"><x xmlns="http://jabber.org/protocol/muc"><password>secret</password></x></presence>`)
	wait(t, "CONTROL: the join reaches the room", func() bool {
		return len(remote.heard(`to="`+room+`/Alice"`, "<password>secret</password>")) == 1
	})
	// The room takes the client in under a nick of its own.
	link.write(`<presence xmlns="jabber:server" from="` + room + `/Alicia" to="alice@example.com/phone"><x xmlns="http://jabber.org/protocol/muc#user"><item affiliation="member" role="participant"/><status code="110"/><status code="210"/></x></presence>`)
	client.expect(t, "CONTROL: the room took alice's client in", `from="`+room+`/Alicia"`, `code="110"`)
	r := xmpp_resource_get("alice@example.com", "phone")
	if r == nil || !r.joined(mustjid(room)) {
		t.Fatal("CONTROL: alice's client is not in the room")
	}
	carol := `to="carol@remote.test/phone"`
	client.send(`<presence xmlns="jabber:client" to="carol@remote.test/phone"/>`)
	wait(t, "CONTROL: alice's client's presence reaches carol", func() bool { return len(remote.heard(carol)) == 1 })

	if _, err := user_close(env.alice, ""); err != nil {
		t.Fatal(err)
	}
	wait(t, "CONTROL: closing tells the room and carol alice's client is gone", func() bool {
		return len(remote.heard(`to="`+room+`/Alice"`, `type="unavailable"`)) == 1 && len(remote.heard(carol, `type="unavailable"`)) == 1
	})
	if code := closure_cancelled(env.alice.UID); code != 200 {
		t.Fatalf("cancel = %d", code)
	}
	wait(t, "THE POINT: the room asked to take alice's client in again, as it joined", func() bool {
		return len(remote.heard(`to="`+room+`/Alicia"`, `<x xmlns="http://jabber.org/protocol/muc">`, "<password>secret</password>", "<history since=")) == 1
	})
	wait(t, "THE POINT: carol is sent alice's client's presence again", func() bool { return len(remote.heard(carol)) == 3 })
}

// TestXMPPClientRoomRejoinAsLastAsked: a client of a closing user that asks
// again to join a room kept for it, under another nick and with another
// password, as a client retrying a join does, is put back in it once the
// closing is cancelled as it asked last.
func TestXMPPClientRoomRejoinAsLastAsked(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	// The test's users table predates the purge timestamp a closing sets.
	db_open("db/users.db").exec("alter table users add column purge integer not null default 0")
	remote := env.remote(t, "remote.test")
	if _, valid := remote.link(t, false); valid != "valid" {
		t.Fatalf("the remote's link: %s", valid)
	}
	client := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "phone")
	room := "den@remote.test"
	muc := `<x xmlns="http://jabber.org/protocol/muc">`
	client.send(`<presence xmlns="jabber:client" to="` + room + `/Alice"><x xmlns="http://jabber.org/protocol/muc"><password>wrong</password></x></presence>`)
	wait(t, "CONTROL: the join reaches the room", func() bool {
		return len(remote.heard(`to="`+room+`/Alice"`, muc, "<password>wrong</password>")) == 1
	})
	if _, err := user_close(env.alice, ""); err != nil {
		t.Fatal(err)
	}
	wait(t, "CONTROL: closing tells the room alice's client is gone", func() bool {
		return len(remote.heard(`to="`+room+`/Alice"`, `type="unavailable"`)) == 1
	})
	client.send(`<presence xmlns="jabber:client" to="` + room + `/Alicia"><x xmlns="http://jabber.org/protocol/muc"><password>right</password></x></presence>`)
	client.send(`<iq xmlns="jabber:client" type="get" id="p1" to="example.com"><ping xmlns="urn:xmpp:ping"/></iq>`)
	client.expect(t, "the stanzas before the ping taken", `id="p1"`, `type="result"`)
	if code := closure_cancelled(env.alice.UID); code != 200 {
		t.Fatalf("cancel = %d", code)
	}
	wait(t, "THE POINT: the room asked to take alice's client in as it asked last", func() bool {
		return len(remote.heard(`to="`+room+`/Alicia"`, muc, "<password>right</password>", "<history since=")) == 1
	})
	if n := len(remote.heard(`to="`+room+`/Alice"`, muc)); n != 1 {
		t.Errorf("THE POINT: the room was asked %d times to take alice's client in under the nick it asked for first", n)
	}
}

// TestXMPPClientWhereItIsBeforePutBack: a client whose user's closing is
// cancelled, and which, before it is put back (xmpp_reappear), joins a room
// it was kept in under another nick, or sends presence of its own to someone
// it was kept sending it, is left where that says: the room is not asked to
// rename it to the nick it was kept under, nor is the presence it sent sent
// over.
func TestXMPPClientWhereItIsBeforePutBack(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	// The test's users table predates the purge timestamp a closing sets.
	db_open("db/users.db").exec("alter table users add column purge integer not null default 0")
	owner := env.raw(t, "bob@example.com", env.mint(t, env.bob, "x2", "Phone"), "phone")
	client := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "phone")
	room := "club@rooms.example.com"
	owner.send(`<presence xmlns="jabber:client" to="` + room + `/Bob"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	owner.expect(t, "the room made", `code="201"`)
	xmpp_configure(t, owner, room, "c1", "muc#roomconfig_roomname", "Club", "muc#roomconfig_persistentroom", "1")
	occupant := func(nick string) bool {
		c := conference_of(room)
		c.lock.Lock()
		defer c.lock.Unlock()
		_, in := c.occupants[nick]
		return in
	}
	// What alice's client sent bob of its own, the latest last.
	directed := func() []string {
		return owner.heard("<presence", `from="alice@example.com/phone"`, `to="bob@example.com/phone"`)
	}
	client.send(`<presence xmlns="jabber:client"/>`)
	client.send(`<presence xmlns="jabber:client" to="` + room + `/Alice"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	wait(t, "CONTROL: alice's client in the room", func() bool { return occupant("Alice") })
	client.send(`<presence xmlns="jabber:client" to="bob@example.com/phone"><status>Before</status></presence>`)
	wait(t, "CONTROL: alice's client's presence reaches bob", func() bool { return len(directed()) == 1 })
	if _, err := user_close(env.alice, ""); err != nil {
		t.Fatal(err)
	}
	wait(t, "CONTROL: closing takes alice's client out of the room", func() bool { return !occupant("Alice") })

	// The cancel has made the account active; the client is yet to be put
	// back.
	db_open("db/users.db").exec("update users set status='active', purge=0 where uid=?", env.alice.UID)
	client.send(`<presence xmlns="jabber:client" to="` + room + `/Other"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	wait(t, "CONTROL: alice's client in the room under the nick it asked for now", func() bool { return occupant("Other") })
	client.send(`<presence xmlns="jabber:client" to="bob@example.com/phone"><status>Between</status></presence>`)
	client.send(`<iq xmlns="jabber:client" type="get" id="p1" to="example.com"><ping xmlns="urn:xmpp:ping"/></iq>`)
	client.expect(t, "the stanzas before the ping taken", `id="p1"`, `type="result"`)
	xmpp_reappear(env.alice.UID)
	// What the client being put back sent bob reaches him before the answer
	// to a ping he sends after.
	owner.send(`<iq xmlns="jabber:client" type="get" id="p2" to="example.com"><ping xmlns="urn:xmpp:ping"/></iq>`)
	owner.expect(t, "the ping answered", `id="p2"`, `type="result"`)
	if occupant("Alice") || !occupant("Other") {
		t.Error("THE POINT: putting alice's client back renamed it to the nick it was kept under")
	}
	if heard := directed(); !strings.Contains(heard[len(heard)-1], "Between") {
		t.Errorf("THE POINT: putting alice's client back sent bob presence over what it sent him since: %v", heard)
	}
}

// TestXMPPClientUnavailableToBareAddress: presence a client sent one of
// someone's clients, and then said was unavailable to the person's bare
// address, which reaches each of their clients, is not sent again once the
// client's user's closing is cancelled, said before the closing or during it.
func TestXMPPClientUnavailableToBareAddress(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	// The test's users table predates the purge timestamp a closing sets.
	db_open("db/users.db").exec("alter table users add column purge integer not null default 0")
	owner := env.raw(t, "bob@example.com", env.mint(t, env.bob, "x2", "Phone"), "phone")
	client := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "phone")
	// The presence alice's client showed bob's.
	shown := func() int {
		n := 0
		for _, s := range owner.heard("<presence", `from="alice@example.com/phone"`) {
			if !strings.Contains(s, `type="unavailable"`) {
				n++
			}
		}
		return n
	}
	pings := 0
	// Each side's stanzas so far are taken, and what was sent bob reached him.
	settled := func() {
		pings++
		id := "p" + strconv.Itoa(pings)
		client.send(`<iq xmlns="jabber:client" type="get" id="` + id + `" to="example.com"><ping xmlns="urn:xmpp:ping"/></iq>`)
		client.expect(t, "the client's stanzas before the ping taken", `id="`+id+`"`, `type="result"`)
		owner.send(`<iq xmlns="jabber:client" type="get" id="` + id + `" to="example.com"><ping xmlns="urn:xmpp:ping"/></iq>`)
		owner.expect(t, "the ping answered", `id="`+id+`"`, `type="result"`)
	}
	cancel := func() {
		if code := closure_cancelled(env.alice.UID); code != 200 {
			t.Fatalf("cancel = %d", code)
		}
	}
	client.send(`<presence xmlns="jabber:client"/>`)

	// Said before the closing.
	client.send(`<presence xmlns="jabber:client" to="bob@example.com/phone"/>`)
	client.send(`<presence xmlns="jabber:client" to="bob@example.com" type="unavailable"/>`)
	settled()
	if n := shown(); n != 1 {
		t.Fatalf("CONTROL: alice's client showed bob's %d times", n)
	}
	if _, err := user_close(env.alice, ""); err != nil {
		t.Fatal(err)
	}
	cancel()
	settled()
	if n := shown(); n != 1 {
		t.Errorf("THE POINT: the cancel showed bob's client again what alice's said was unavailable to bob before closing: shown %d times", n)
	}

	// Said during it.
	if _, err := user_close(env.alice, ""); err != nil {
		t.Fatal(err)
	}
	client.send(`<presence xmlns="jabber:client" to="bob@example.com/phone"/>`)
	client.send(`<presence xmlns="jabber:client" to="bob@example.com" type="unavailable"/>`)
	settled()
	cancel()
	settled()
	if n := shown(); n != 1 {
		t.Errorf("THE POINT: the cancel showed bob's client again what alice's said was unavailable to bob while closing: shown %d times", n)
	}
}

// mustjid parses an address known to be good.
func mustjid(text string) jid.JID {
	return jid.MustParse(text)
}

// TestXMPPReactions: a reaction (XEP-0444) to a message reaches chat as a
// reaction event, by the message it is to, its first emoji the one kept and
// none withdrawing it; chat's reaction through a hosted account goes as the
// person's whole set, known by the message, and withdrawing it sends none.
func TestXMPPReactions(t *testing.T) {
	env := create_xmpp_server_env(t)
	fake := env.apps(t)
	fake.allow(env.alice, "bob@example.com")
	fake.allow(env.bob, "alice@example.com")
	_, b := env.pair(t)

	b.send(t, `<message xmlns="jabber:client" to="alice@example.com" type="chat" id="r1"><reactions xmlns="urn:xmpp:reactions:0" id="m1"><reaction>👍</reaction><reaction>😂</reaction></reactions></message>`)
	event := env.log.find(t, "reaction", func(e map[string]any) bool { return e["account"] == "x1" && e["id"] == "m1" })
	if event["reaction"] != "👍" || event["from"] != "xmpp:bob@example.com" || event["event"] != "reaction|m1" {
		t.Errorf("THE POINT: the reaction: %v", event)
	}
	b.send(t, `<message xmlns="jabber:client" to="alice@example.com" type="chat" id="r2"><reactions xmlns="urn:xmpp:reactions:0" id="m2"/></message>`)
	withdrawn := env.log.find(t, "reaction", func(e map[string]any) bool { return e["account"] == "x1" && e["id"] == "m2" })
	if withdrawn["reaction"] != "" {
		t.Errorf("THE POINT: a withdrawn reaction: %v", withdrawn)
	}

	result := sl_decode(xmpp_call(t, env.alice, api_account_object_create, sl.Tuple{sl.String("x1"), xmpp_object("conversation", "xmpp:bob@example.com", "reaction", "😍", "message", "m3")})).(map[string]any)
	if result["id"] != "reaction|m3" {
		t.Errorf("the reaction's id: %v", result)
	}
	b.expect(t, "THE POINT: chat's reaction", `urn:xmpp:reactions:0`, `id="m3"`, "😍</reaction>")
	xmpp_call(t, env.alice, api_account_object_delete, sl.Tuple{sl.String("x1"), sl.String("reaction|m3")}, sl.Tuple{sl.String("conversation"), sl.String("xmpp:bob@example.com")})
	wait(t, "THE POINT: the reaction withdrawn", func() bool {
		for _, text := range b.heard(`urn:xmpp:reactions:0`, `id="m3"`) {
			if !strings.Contains(text, "</reaction>") {
				return true
			}
		}
		return false
	})
}

// TestXMPPSubscriptionRequestsBounded: a request from someone the account has
// nothing with waits for the user whatever chat's rule takes, but is refused
// for now, never denied, past what its sender may ask in a minute, past what
// all of their domain may, and past the requests the account keeps; one kept
// and not answered goes after its time, people told.
func TestXMPPSubscriptionRequestsBounded(t *testing.T) {
	env := create_xmpp_server_env(t)
	fake := env.apps(t)
	a, b := env.pair(t)
	bob := &xmpp_account{user: env.bob, id: "x2", address: mustjid("bob@example.com")}
	a.send(t, `<presence xmlns="jabber:client" to="bob@example.com" type="subscribe"/>`)
	b.expect(t, "THE POINT: a stranger's request at bob's client, though his chat does not take her", `type="subscribe"`, `from="alice@example.com"`)
	if item := xmpp_row(bob, "alice@example.com"); item == nil || !item.pending {
		t.Errorf("THE POINT: a stranger's request not kept: %+v", item)
	}
	wait(t, "THE POINT: bob's people told of the request", func() bool {
		return len(fake.called("xmpp/roster", "user", "u-bob", "address", "alice@example.com", "event", "invite")) == 1
	})
	a.silent(t, "alice told her request is refused", `type="unsubscribed"`)

	saved := xmpp_pending_maximum
	xmpp_pending_maximum = 4
	t.Cleanup(func() { xmpp_pending_maximum = saved })
	request := func(n int) *xmpp_item {
		address := "s" + itoa(n) + "@remote.test"
		xmpp_subscription_in(bob, "subscribe", mustjid(address), xmpp_make("presence", "", "type", "subscribe"))
		return xmpp_row(bob, address)
	}
	for n := 1; n <= 3; n++ {
		if item := request(n); item == nil || !item.pending {
			t.Fatalf("THE POINT: request %d from a stranger: %+v", n, item)
		}
	}
	if item := request(4); item != nil {
		t.Errorf("THE POINT: a request past what the account keeps: %+v", item)
	}
	xmpp_pending_maximum = 100

	// The budget is the sender's: one who has asked as often as they may is
	// refused, someone else of their domain is not; and the domain's own,
	// behind it, holds them all.
	limit := rate_limit_subscription_sender.limit
	for range limit {
		rate_limit_subscription_sender.allow("busy@remote.test")
	}
	xmpp_subscription_in(bob, "subscribe", mustjid("busy@remote.test"), xmpp_make("presence", "", "type", "subscribe"))
	if item := xmpp_row(bob, "busy@remote.test"); item != nil {
		t.Errorf("THE POINT: a request from a sender past their budget: %+v", item)
	}
	if item := request(5); item == nil {
		t.Error("THE POINT: a request refused for another sender of the domain asking often")
	}
	backstop := rate_limit_subscription_domain.limit
	rate_limit_subscription_domain.lock.Lock()
	used := 0
	if entry := rate_limit_subscription_domain.entries["remote.test"]; entry != nil {
		used = entry.count
	}
	rate_limit_subscription_domain.limit = used + 1
	rate_limit_subscription_domain.lock.Unlock()
	t.Cleanup(func() { rate_limit_subscription_domain.limit = backstop })
	if item := request(6); item == nil {
		t.Error("a request within the domain's budget was refused")
	}
	if item := request(7); item != nil {
		t.Errorf("THE POINT: a request past what the domain may ask in a minute: %+v", item)
	}
	rate_limit_subscription_domain.limit = backstop

	// One domain holds a share of the requests waiting, not the whole pool;
	// and where the pool is full, a sender of a domain holding none is taken,
	// the oldest stranger's request of a domain holding more than one giving
	// way, and a second of the same new domain is not.
	share := xmpp_pending_share
	xmpp_pending_share = 2
	t.Cleanup(func() { xmpp_pending_share = share })
	ask := func(address string) *xmpp_item {
		xmpp_subscription_in(bob, "subscribe", mustjid(address), xmpp_make("presence", "", "type", "subscribe"))
		return xmpp_row(bob, address)
	}
	if ask("a1@crowd.test") == nil || ask("a2@crowd.test") == nil {
		t.Fatal("CONTROL: a domain's requests within its share were refused")
	}
	if item := ask("a3@crowd.test"); item != nil {
		t.Errorf("THE POINT: a request past its domain's share: %+v", item)
	}
	if item := ask("b1@other.test"); item == nil {
		t.Error("THE POINT: a request of another domain refused once one domain had its share")
	}
	waiting := func() int {
		return db_user_brief(env.bob, "networks").integer("select count(*) from roster where account='x2' and pending=1")
	}
	full := waiting()
	xmpp_pending_maximum = full
	if xmpp_row(bob, "s1@remote.test") == nil {
		t.Fatal("CONTROL: the oldest request of a domain holding more than one is not held")
	}
	if item := ask("c1@new.test"); item == nil || xmpp_row(bob, "s1@remote.test") != nil || waiting() != full {
		t.Errorf("THE POINT: with the requests full, a new domain's request = %+v, the oldest of a domain holding more than one kept %v, %d waiting, want %d", item, xmpp_row(bob, "s1@remote.test") != nil, waiting(), full)
	}
	wait(t, "THE POINT: people told the request that gave way went", func() bool {
		return len(fake.called("xmpp/roster", "user", "u-bob", "address", "s1@remote.test", "pending", false)) == 1
	})
	if item := ask("c2@new.test"); item != nil || waiting() != full {
		t.Errorf("THE POINT: with the requests full, a second request of a domain holding one = %+v, %d waiting", item, waiting())
	}
	xmpp_pending_maximum, xmpp_pending_share = 100, share

	// A request refused for now is answered as such, never as a denial.
	xmpp_pending_maximum = 0
	b.send(t, `<presence xmlns="jabber:client" to="alice@example.com" type="subscribe"/>`)
	b.expect(t, "THE POINT: bob told his request waits on the limits", `type="error"`, `resource-constraint`)
	b.silent(t, "THE POINT: bob told his request is denied", `type="unsubscribed"`)
	xmpp_pending_maximum = 100

	db := db_user(env.bob, "networks")
	db.exec("insert into roster (account, address, subscription, pending, listed, created, updated) values ('x2', 'old@remote.test', 'none', 1, 0, 1, 1), ('x2', 'listed@remote.test', 'none', 1, 1, 1, 1)")
	db.close()
	xmpp_pending_expire(bob)
	if item := xmpp_row(bob, "old@remote.test"); item != nil {
		t.Errorf("THE POINT: a request past its time kept: %+v", item)
	}
	if item := xmpp_row(bob, "listed@remote.test"); item == nil {
		t.Error("a contact on the roster went with its old request")
	}
	wait(t, "THE POINT: people told the request went", func() bool {
		return len(fake.called("xmpp/roster", "user", "u-bob", "address", "old@remote.test", "pending", false)) == 1
	})
}

// TestXMPPUpkeepPassesOverAFailingAccount: the hourly upkeep passes over an
// account whose database refuses its writes, and expires the requests of the
// accounts after it as ever.
func TestXMPPUpkeepPassesOverAFailingAccount(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	hosted := xmpp_hosted()
	if len(hosted) != 2 || hosted[0].user.UID == hosted[1].user.UID {
		t.Fatalf("CONTROL: the accounts hosted are %v, want alice's and bob's", hosted)
	}
	first, last := hosted[0], hosted[1]
	for _, a := range hosted {
		db := db_user(a.user, "networks")
		db.exec("insert into roster (account, address, subscription, pending, listed, created, updated) values (?, 'old@remote.test', 'none', 1, 0, 1, 1)", a.id)
		db.close()
	}
	refusing := db_user(first.user, "networks")
	refusing.exec("create trigger refuse_expiry before delete on roster begin select raise(abort, 'refused'); end")
	refusing.close()
	// As xmpp_links_manager runs it.
	guard("XMPP upkeep", nil, xmpp_links_upkeep)
	if item := xmpp_row(first, "old@remote.test"); item == nil {
		t.Fatal("CONTROL: the request on the account refusing its writes went")
	}
	if item := xmpp_row(last, "old@remote.test"); item != nil {
		t.Errorf("THE POINT: the account after one whose database refused its writes kept a request past its time: %+v", item)
	}
}

// TestXMPPDelayForgedStripped: a time a message to a hosted account claims
// the account or its server stamped it with, which its sender wrote, is
// taken out before the account's clients are given it, and the apps are told
// of it as taken now; from a client here or from another server. A time the
// sender gives as their own stays with the message.
func TestXMPPDelayForgedStripped(t *testing.T) {
	env := create_xmpp_server_env(t)
	fake := env.apps(t)
	remote := env.remote(t, "remote.test")
	a, b := env.pair(t)
	fake.allow(env.alice, "bob@example.com")
	fake.allow(env.alice, "carol@remote.test")
	told := func(body string) int64 {
		return as_int64(env.log.find(t, "message", func(e map[string]any) bool { return e["account"] == "x1" && e["body"] == body })["created"])
	}

	b.send(t, `<message xmlns="jabber:client" to="alice@example.com" type="chat" id="d1"><body>Back then</body><delay xmlns="urn:xmpp:delay" from="example.com" stamp="2020-01-01T00:00:00Z"/><x xmlns="jabber:x:delay" from="alice@example.com" stamp="20200101T00:00:00"/><delay xmlns="urn:xmpp:delay" from="bob@example.com" stamp="2021-01-01T00:00:00Z"/></message>`)
	given := a.expect(t, "bob's message at alice's client", "Back then")
	if strings.Contains(given, "2020") {
		t.Errorf("THE POINT: a time bob claimed alice's server or alice stamped reached her client: %s", given)
	}
	if !strings.Contains(given, "2021") {
		t.Errorf("CONTROL: the time bob gave as his own was taken out: %s", given)
	}
	if created := told("Back then"); created < now()-60 {
		t.Errorf("THE POINT: bob's message told as made at %d, want now", created)
	}

	x, answer := remote.link(t, false)
	if answer != "valid" {
		t.Fatalf("CONTROL: the remote's link was refused: %s", answer)
	}
	x.write(`<message xmlns="jabber:server" from="carol@remote.test/phone" to="alice@example.com" type="chat" id="d2"><body>Earlier still</body><delay xmlns="urn:xmpp:delay" from="alice@example.com" stamp="2019-01-01T00:00:00Z"/></message>`)
	given = a.expect(t, "carol's message at alice's client", "Earlier still")
	if strings.Contains(given, "2019") {
		t.Errorf("THE POINT: a time carol claimed alice stamped reached her client: %s", given)
	}
	if created := told("Earlier still"); created < now()-60 {
		t.Errorf("THE POINT: carol's message told as made at %d, want now", created)
	}

	// A message the account takes is taken now, by its own server, whatever
	// time it carries: a stamp that came past the stripping is its sender's.
	s, err := xmpp_parse(`<message xmlns="jabber:client" from="carol@remote.test/phone" to="alice@example.com" type="chat" id="d3"><body>Past the strip</body><delay xmlns="urn:xmpp:delay" from="example.com" stamp="2018-01-01T00:00:00Z"/></message>`)
	if err != nil {
		t.Fatal(err)
	}
	alice := &xmpp_account{user: env.alice, id: "x1", address: mustjid("alice@example.com")}
	xmpp_message_in(alice, s, mustjid("carol@remote.test/phone"), mustjid("alice@example.com"), false)
	if created := told("Past the strip"); created < now()-60 {
		t.Errorf("THE POINT: a message carrying its recipient's server's stamp told as made at %d, want now", created)
	}
}

// TestXMPPRoomPrivateDelayTakenNow: a private message from someone in a room
// to Mochi's own sessions is taken now, whatever time it carries, which is its
// sender's word: a stamp claiming the recipient's own address is not taken.
func TestXMPPRoomPrivateDelayTakenNow(t *testing.T) {
	saved := xmpp_history_wait
	xmpp_history_wait = 100 * time.Millisecond
	t.Cleanup(func() { xmpp_history_wait = saved })
	env := create_xmpp_server_env(t)
	env.apps(t)
	alice := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "phone")
	room := "club@rooms.example.com"
	alice.send(`<presence xmlns="jabber:client" to="` + room + `/Alice"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	alice.expect(t, "the room made", `code="201"`)
	xmpp_configure(t, alice, room, "c1", "muc#roomconfig_persistentroom", "1")
	xmpp_call(t, env.bob, api_account_room_join, sl.Tuple{sl.String("x2"), sl.String(room)})
	alice.expect(t, "bob joined", `from="`+room+`/bob"`)
	a := &xmpp_account{user: env.bob, id: "x2", address: jid.MustParse("bob@example.com")}
	s, err := xmpp_parse(`<message xmlns="jabber:client" from="` + room + `/Alice" to="bob@example.com/mochi" type="chat" id="p1"><body>Privately then</body><x xmlns="http://jabber.org/protocol/muc#user"/><delay xmlns="urn:xmpp:delay" from="bob@example.com" stamp="2018-01-01T00:00:00Z"/></message>`)
	if err != nil {
		t.Fatal(err)
	}
	xmpp_room_in(a, s, jid.MustParse(room+"/Alice"))
	event := env.log.find(t, "message", func(e map[string]any) bool { return e["account"] == "x2" && e["body"] == "Privately then" })
	if created := as_int64(event["created"]); created < now()-60 {
		t.Errorf("THE POINT: a private message through a room told as made at %d, by a stamp claiming its recipient", created)
	}
	// The join settles before the test's databases go.
	wait(t, "the join settled", func() bool { return xmpp_joining_of(a, room) == nil })
}

// TestXMPPErrorsAnswerWhatWasSent: an error message reaches the account's
// clients from an address one of them or Mochi's own sessions wrote to, and
// not from anyone else the acceptance rule does not take.
func TestXMPPErrorsAnswerWhatWasSent(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	a, b := env.pair(t)
	refusal := func(id string) {
		b.send(t, `<message xmlns="jabber:client" to="alice@example.com" type="error" id="`+id+`"><body>Bounced `+id+`</body><error type="cancel"><item-not-found xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></message>`)
	}
	refusal("e1")
	a.silent(t, "THE POINT: an error from someone alice never wrote to", "Bounced e1")
	a.send(t, `<message xmlns="jabber:client" to="bob@example.com" type="chat" id="m1"><body>Hello</body></message>`)
	time.Sleep(200 * time.Millisecond)
	refusal("e2")
	a.expect(t, "THE POINT: the error from the address alice's client wrote to", "Bounced e2")

	xmpp_written_lock.Lock()
	xmpp_written = map[string]time.Time{}
	xmpp_written_lock.Unlock()
	xmpp_call(t, env.alice, api_account_object_create, sl.Tuple{sl.String("x1"), xmpp_object("conversation", "xmpp:bob@example.com", "content", "From Mochi")})
	refusal("e3")
	a.expect(t, "THE POINT: the error from the address Mochi's own session wrote to", "Bounced e3")
}

// TestXMPPQueueNotStranded: work put on a user's queue as its teller ends is
// done all the same.
func TestXMPPQueueNotStranded(t *testing.T) {
	// Under the lock a teller reads it under as it starts.
	xmpp_queues_lock.Lock()
	saved := xmpp_teller_idle
	xmpp_teller_idle = time.Microsecond
	xmpp_queues_lock.Unlock()
	t.Cleanup(func() {
		xmpp_queues_lock.Lock()
		xmpp_teller_idle = saved
		xmpp_queues_lock.Unlock()
	})
	var lock sync.Mutex
	done := 0
	var group sync.WaitGroup
	for user := range 40 {
		group.Add(1)
		go func() {
			defer group.Done()
			u := &User{UID: "u-queue-" + itoa(user)}
			for range 500 {
				xmpp_queue(u, func() {
					lock.Lock()
					done++
					lock.Unlock()
				})
				time.Sleep(time.Duration(user%3) * time.Microsecond)
			}
		}()
	}
	group.Wait()
	wait(t, "THE POINT: every piece of work done", func() bool {
		lock.Lock()
		defer lock.Unlock()
		return done == 40*500
	})
}
